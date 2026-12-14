// Command consumer is an outside application of workload. CI copies it into a fresh
// module outside this repository and builds it against the latest release from the
// public Go module proxy, so it sees only the released API.
//
// It runs one assignment through workload.EngineDriver on a real engine and checks, in
// order: the container serves on its published endpoint; a container killed from
// outside is relaunched without the assignment ever owning two; and a desired stop is
// confirmed, leaving no container behind.
//
//	consumer -engine docker|podman|apple-container
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os/exec"
	"runtime/debug"
	"strconv"
	"time"

	"github.com/webong/workload"
	"github.com/webong/workload/oci"
	"github.com/webong/workload/oci/applecontainer"
	"github.com/webong/workload/oci/docker"
	"github.com/webong/workload/oci/podman"
)

const image = "docker.io/library/busybox:1.36.1"

// web is the app's own definition: busybox httpd serving one file.
type web struct{ obs oci.Observation }

func (web) Type() string                                        { return "consumer-web" }
func (web) Supports(string) bool                                { return true }
func (web) Validate(ctx context.Context, _ workload.Spec) error { return ctx.Err() }
func (w web) Prepare(ctx context.Context, _ workload.Spec, _ workload.Placement) (workload.LaunchSpec, error) {
	var limits workload.ResourceLimits
	if w.obs.Has(oci.CapMemoryLimit) {
		limits.MemoryBytes = 256 << 20
	}
	if w.obs.Has(oci.CapPIDsLimit) {
		limits.PIDs = 64
	}
	script := "mkdir -p /www && echo consumer-ok > /www/index.html && trap 'exit 0' TERM; httpd -f -p 8080 -h /www & wait $!"
	return workload.LaunchSpec{Image: image, Executable: "sh", Arguments: []string{"-c", script},
		Endpoints: []workload.EndpointSpec{{Name: "http", Port: 8080}}, Limits: limits}, ctx.Err()
}

func main() {
	engineName := flag.String("engine", "docker", "docker, podman or apple-container")
	flag.Parse()
	log.SetFlags(log.Ltime | log.Lmicroseconds)
	if err := run(*engineName); err != nil {
		log.Fatalf("FAIL: %v", err)
	}
	log.Print("PASS")
}

func run(engineName string) error {
	if bi, ok := debug.ReadBuildInfo(); ok {
		for _, d := range bi.Deps {
			if d.Path == "github.com/webong/workload" {
				log.Printf("workload %s", d.Version)
			}
		}
	}
	var engine oci.Engine
	binary := engineName
	switch engineName {
	case "docker":
		engine = docker.New(docker.Config{})
	case "podman":
		engine = podman.New(podman.Config{})
	case "apple-container":
		binary = "container"
		engine = applecontainer.New(applecontainer.Config{})
	default:
		return fmt.Errorf("unknown engine %q", engineName)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()

	obs, err := engine.Observe(ctx, oci.ObserveRequest{})
	if err != nil || !obs.Available {
		return fmt.Errorf("engine unavailable: %v %s", err, obs.Error)
	}
	log.Printf("engine %s %s, boundary %s, rootless %v", obs.Engine, obs.EngineVersion, obs.Boundary, obs.Rootless)
	if _, err := engine.Pull(ctx, oci.PullRequest{Image: image}); err != nil {
		return fmt.Errorf("pull: %w", err)
	}

	const driverName = "app-engine" // the app names its own driver
	node := "consumer-" + strconv.FormatInt(time.Now().UnixNano(), 36)
	driver, err := workload.NewEngineDriver(workload.EngineDriverConfig{Engine: engine, Driver: driverName, NodeID: node,
		PublishHost: "127.0.0.1", StartTimeout: 2 * time.Minute, StopTimeout: 30 * time.Second})
	if err != nil {
		return err
	}
	m, err := workload.NewManager(workload.Options{NodeID: node, Drivers: map[string]workload.Driver{driverName: driver},
		Definitions: []workload.Definition{web{obs}}, PollInterval: 100 * time.Millisecond,
		StartTimeout: 2 * time.Minute, StopTimeout: 30 * time.Second})
	if err != nil {
		return err
	}
	spec := workload.Spec{ID: node + "-web", AssignmentID: node + "-a1", Type: "consumer-web", Driver: driverName,
		DesiredState: workload.DesiredRunning, Revision: 1, Configuration: json.RawMessage(`{}`), LeaseUntil: time.Now().Add(10 * time.Minute)}
	if err := m.Apply(ctx, workload.Snapshot{Assignments: []workload.Spec{spec}}); err != nil {
		return err
	}
	runCtx, stopRun := context.WithCancel(ctx)
	runErr := make(chan error, 1)
	go func() { runErr <- m.Run(runCtx) }()
	defer func() {
		stopRun()
		if err := <-runErr; err != nil && !errors.Is(err, context.Canceled) {
			log.Printf("manager run: %v", err)
		}
		shut, cancelShut := context.WithTimeout(context.Background(), time.Minute)
		defer cancelShut()
		if err := m.Shutdown(shut); err != nil {
			log.Printf("shutdown: %v", err)
		}
	}()

	owned := func() ([]oci.Container, error) {
		res, err := engine.List(ctx, oci.ListRequest{Labels: map[string]string{"workload.provisioning.instance": spec.AssignmentID}})
		return res.Containers, err
	}
	// serving waits until a container newer than not runs, the manager reports it
	// running, and its endpoint answers; at no sample may two containers exist. A
	// container is newer when its ID differs or, on engines whose IDs are names, when it
	// started later.
	serving := func(not oci.Container) (oci.Container, error) {
		deadline := time.Now().Add(3 * time.Minute)
		for time.Now().Before(deadline) {
			cs, err := owned()
			if err != nil {
				return oci.Container{}, err
			}
			if len(cs) > 1 {
				return oci.Container{}, fmt.Errorf("assignment owns %d containers at once", len(cs))
			}
			newer := len(cs) == 1 && (cs[0].ID != not.ID || cs[0].State.StartedAt.After(not.State.StartedAt))
			if newer && cs[0].State.Running {
				for _, r := range m.Status() {
					if r.AssignmentID == spec.AssignmentID && r.State == "running" && len(r.Endpoints) == 1 {
						if body, err := get(ctx, r.Endpoints[0]); err == nil && body == "consumer-ok\n" {
							return cs[0], nil
						}
					}
				}
			}
			time.Sleep(100 * time.Millisecond)
		}
		return oci.Container{}, fmt.Errorf("assignment never served; status %+v", m.Status())
	}

	first, err := serving(oci.Container{})
	if err != nil {
		return err
	}
	log.Printf("serving from %.12s", first.ID)

	if out, err := exec.CommandContext(ctx, binary, "kill", first.ID).CombinedOutput(); err != nil {
		return fmt.Errorf("outside kill: %v: %s", err, out)
	}
	second, err := serving(first)
	if err != nil {
		return fmt.Errorf("after outside kill: %w", err)
	}
	log.Printf("relaunched as %.12s, started %s", second.ID, second.State.StartedAt.Format(time.RFC3339Nano))

	spec.DesiredState, spec.Revision = workload.DesiredStopped, 2
	if err := m.Apply(ctx, workload.Snapshot{Assignments: []workload.Spec{spec}}); err != nil {
		return err
	}
	deadline := time.Now().Add(2 * time.Minute)
	for {
		cs, err := owned()
		if err != nil {
			return err
		}
		if len(cs) == 0 {
			break
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("desired stop left %d containers", len(cs))
		}
		time.Sleep(100 * time.Millisecond)
	}
	log.Print("desired stop confirmed; no container left")
	return nil
}

func get(ctx context.Context, e workload.Endpoint) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+e.Host+":"+strconv.Itoa(e.Port)+"/", nil)
	if err != nil {
		return "", err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, 1<<10))
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("status %d", resp.StatusCode)
	}
	return string(b), err
}
