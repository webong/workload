//go:build linux || darwin

package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/webong/workload"
	"github.com/webong/workload/oci"
	"github.com/webong/workload/oci/applecontainer"
	ocidocker "github.com/webong/workload/oci/docker"
	"github.com/webong/workload/oci/podman"
)

// The restart tests below run the EngineDriver on every engine this host has: Docker,
// Podman and Apple Container. An unavailable engine is skipped, except Docker when
// WORKLOAD_TEST_REQUIRE_DOCKER is set and Podman when WORKLOAD_TEST_REQUIRE_PODMAN is. The binaries are chosen as in the engines' own
// tests (WORKLOAD_TEST_DOCKER_BINARY, WORKLOAD_TEST_PODMAN_BINARY,
// WORKLOAD_TEST_APPLE_CONTAINER_BINARY), and only the outside actor's kill and stop use
// the CLI directly; everything else goes through the engine.

type restartEngine struct {
	driver string
	binary string
	prefix []string // global CLI arguments, such as a Docker context
	engine oci.Engine
	obs    oci.Observation
}

func engineImage() string {
	if i := os.Getenv("WORKLOAD_TEST_OCI_IMAGE"); i != "" {
		return i
	}
	return "docker.io/library/busybox:1.36.1"
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

// restartEngineFor returns the named engine, observed and with the test image pulled, or
// skips the test.
func restartEngineFor(t *testing.T, driver string) restartEngine {
	t.Helper()
	if testing.Short() {
		t.Skip("short mode")
	}
	e := restartEngine{driver: driver}
	required := false
	switch driver {
	case workload.DriverDocker:
		e.binary = envOr("WORKLOAD_TEST_DOCKER_BINARY", "docker")
		cfg := ocidocker.Config{Binary: e.binary, Context: os.Getenv("WORKLOAD_TEST_DOCKER_CONTEXT")}
		if cfg.Context != "" {
			e.prefix = []string{"--context", cfg.Context}
		}
		e.engine = ocidocker.New(cfg)
		required = os.Getenv("WORKLOAD_TEST_REQUIRE_DOCKER") != ""
	case workload.DriverPodman:
		e.binary = envOr("WORKLOAD_TEST_PODMAN_BINARY", "podman")
		cfg := podman.Config{Binary: e.binary, Connection: os.Getenv("WORKLOAD_TEST_PODMAN_CONNECTION")}
		if cfg.Connection != "" {
			e.prefix = []string{"--connection", cfg.Connection}
		}
		e.engine = podman.New(cfg)
		required = os.Getenv("WORKLOAD_TEST_REQUIRE_PODMAN") != ""
	case workload.DriverAppleContainer:
		e.binary = envOr("WORKLOAD_TEST_APPLE_CONTAINER_BINARY", "container")
		e.engine = applecontainer.New(applecontainer.Config{Binary: e.binary})
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	unavailable := func(format string, args ...any) {
		t.Helper()
		if required {
			t.Fatalf(format, args...)
		}
		t.Skipf(format, args...)
	}
	obs, err := e.engine.Observe(ctx, oci.ObserveRequest{})
	if err != nil || !obs.Available {
		unavailable("%s is unavailable: %v %s", driver, err, obs.Error)
	}
	if _, err := e.engine.Pull(ctx, oci.PullRequest{Image: engineImage()}); err != nil {
		unavailable("the test image cannot be pulled with %s: %v", driver, err)
	}
	e.obs = obs
	return e
}

func (e restartEngine) config(t *testing.T) workload.EngineDriverConfig {
	return workload.EngineDriverConfig{Engine: e.engine, Driver: e.driver, NodeID: uniqueID(), TargetID: uniqueID(),
		PublishHost: "127.0.0.1", StartTimeout: 2 * time.Minute, StopTimeout: 30 * time.Second}
}

func (e restartEngine) newDriver(t *testing.T, c workload.EngineDriverConfig) *workload.EngineDriver {
	t.Helper()
	d, err := workload.NewEngineDriver(c)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

// run invokes the engine's CLI as an outside actor would.
func (e restartEngine) run(t *testing.T, args ...string) {
	t.Helper()
	if out, err := exec.CommandContext(t.Context(), e.binary, append(append([]string(nil), e.prefix...), args...)...).CombinedOutput(); err != nil {
		t.Fatalf("%s %s: %v: %s", e.binary, strings.Join(args, " "), err, out)
	}
}

// containers lists every container, running or not, that carries the assignment.
func (e restartEngine) containers(t *testing.T, assignment string) []oci.Container {
	t.Helper()
	// Not t.Context: cleanups call this after the test's context is canceled.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	res, err := e.engine.List(ctx, oci.ListRequest{Labels: map[string]string{"workload.provisioning.instance": assignment}})
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	return res.Containers
}

// engineHTTPDefinition serves busybox httpd on a named endpoint, with the limits the
// engine declares.
type engineHTTPDefinition struct{ obs oci.Observation }

func (engineHTTPDefinition) Type() string                                        { return "engine-restart-http" }
func (engineHTTPDefinition) Supports(string) bool                                { return true }
func (engineHTTPDefinition) Validate(ctx context.Context, _ workload.Spec) error { return ctx.Err() }
func (d engineHTTPDefinition) Prepare(ctx context.Context, _ workload.Spec, _ workload.Placement) (workload.LaunchSpec, error) {
	var limits workload.ResourceLimits
	if d.obs.Has(oci.CapMemoryLimit) {
		limits.MemoryBytes = 256 << 20 // Apple Container needs at least 200 MiB
	}
	if d.obs.Has(oci.CapPIDsLimit) {
		limits.PIDs = 64
	}
	// As PID 1, httpd would ignore SIGTERM; the shell exits on it so stops are prompt.
	return workload.LaunchSpec{Image: engineImage(), Executable: "sh", Arguments: []string{"-c", "trap 'exit 0' TERM; httpd -f -p 8080 & wait $!"},
		Endpoints: []workload.EndpointSpec{{Name: "http", Port: 8080}}, Limits: limits}, ctx.Err()
}

var restartDrivers = []string{workload.DriverDocker, workload.DriverPodman, workload.DriverAppleContainer}

// A container that exits is relaunched by the manager, and at no observed moment does the
// assignment own more than one container.
func TestEngineRestartAfterExitCreatesNoDuplicates(t *testing.T) {
	for _, driver := range restartDrivers {
		t.Run(driver, func(t *testing.T) {
			e := restartEngineFor(t, driver)
			c := e.config(t)
			m, err := workload.NewManager(workload.Options{NodeID: c.NodeID, Drivers: map[string]workload.Driver{driver: e.newDriver(t, c)},
				Definitions: []workload.Definition{engineHTTPDefinition{e.obs}}, PollInterval: 100 * time.Millisecond,
				StartTimeout: 2 * time.Minute, StopTimeout: 30 * time.Second})
			if err != nil {
				t.Fatal(err)
			}
			spec := workload.Spec{ID: uniqueID(), AssignmentID: uniqueID(), Type: "engine-restart-http", Driver: driver,
				DesiredState: workload.DesiredRunning, Revision: 1, Configuration: json.RawMessage(`{}`), LeaseUntil: time.Now().Add(10 * time.Minute)}
			if err := m.Apply(t.Context(), workload.Snapshot{Assignments: []workload.Spec{spec}}); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			runErr := make(chan error, 1)
			go func() { runErr <- m.Run(ctx) }()
			t.Cleanup(func() {
				cancel()
				// Cancellation that lands mid-reconcile is reported with the shutdown result.
				if err := <-runErr; err != nil && !errors.Is(err, context.Canceled) {
					t.Errorf("manager shutdown: %v", err)
				}
				if left := e.containers(t, spec.AssignmentID); len(left) != 0 {
					t.Errorf("confirmed stop left containers: %+v", left)
				}
			})

			// waitRunning samples the assignment's containers until a new one runs and the
			// manager reports it ready, failing as soon as two exist at once. A container is
			// new when its ID differs from not, or, on engines whose IDs are names, when the
			// one with that ID was seen not running since the kill.
			waitRunning := func(not string) string {
				t.Helper()
				deadline := time.Now().Add(3 * time.Minute)
				previousEnded := not == ""
				for time.Now().Before(deadline) {
					states := e.containers(t, spec.AssignmentID)
					if len(states) > 1 {
						t.Fatalf("assignment owns %d containers at once: %+v", len(states), states)
					}
					if len(states) == 0 || !states[0].State.Running {
						previousEnded = true
					}
					fresh := len(states) == 1 && (states[0].ID != not || previousEnded)
					if _, ready := readyEndpoint(m, spec.AssignmentID); ready && fresh && states[0].State.Running {
						return states[0].ID
					}
					time.Sleep(50 * time.Millisecond)
				}
				t.Fatalf("assignment never became ready; status %+v", m.Status())
				return ""
			}

			previous := waitRunning("")
			for range 2 {
				e.run(t, "kill", previous)
				next := waitRunning(previous)
				states := e.containers(t, spec.AssignmentID)
				if len(states) != 1 || states[0].ID != next {
					t.Fatalf("after restart: %+v", states)
				}
				previous = next
			}
		})
	}
}

// A new controller adopts the running container, and replaces an exited one, without
// ever leaving two containers for the assignment.
func TestEngineControllerRestartAdoptsWithoutDuplicates(t *testing.T) {
	for _, driver := range restartDrivers {
		t.Run(driver, func(t *testing.T) {
			e := restartEngineFor(t, driver)
			c := e.config(t)
			definition := engineHTTPDefinition{e.obs}
			spec := workload.Spec{ID: uniqueID(), AssignmentID: uniqueID(), Type: "engine-restart-http", Driver: driver,
				DesiredState: workload.DesiredRunning, Revision: 1, Configuration: json.RawMessage(`{}`), LeaseUntil: time.Now().Add(10 * time.Minute)}
			first, err := e.newDriver(t, c).Start(t.Context(), spec, definition)
			cleanupProcess(t, first)
			if err != nil {
				t.Fatal(err)
			}
			before := e.containers(t, spec.AssignmentID)
			if len(before) != 1 {
				t.Fatalf("first start: %+v", before)
			}

			restarted := e.newDriver(t, c)
			if err := restarted.PrepareDesired(t.Context(), map[string]workload.Spec{spec.AssignmentID: spec}); err != nil {
				t.Fatal(err)
			}
			adopted, err := restarted.Start(t.Context(), spec, definition)
			cleanupProcess(t, adopted)
			if err != nil {
				t.Fatal(err)
			}
			after := e.containers(t, spec.AssignmentID)
			if len(after) != 1 || after[0].ID != before[0].ID || adopted.PID() != first.PID() {
				t.Fatalf("restart did not adopt: before %+v after %+v", before, after)
			}

			// The container exits while no controller is watching; the next controller replaces it.
			e.run(t, "stop", "--time", "1", before[0].ID)
			replaced, err := e.newDriver(t, c).Start(t.Context(), spec, definition)
			cleanupProcess(t, replaced)
			if err != nil {
				t.Fatal(err)
			}
			final := e.containers(t, spec.AssignmentID)
			// Engines whose IDs are names reuse the ID; a later start shows the replacement.
			same := final[0].ID == before[0].ID && !final[0].State.StartedAt.After(before[0].State.StartedAt)
			if len(final) != 1 || same || !final[0].State.Running {
				t.Fatalf("exited container was not replaced exactly once: %+v", final)
			}
			assertStopped(t, replaced)
			if left := e.containers(t, spec.AssignmentID); len(left) != 0 {
				t.Fatalf("confirmed stop left containers: %+v", left)
			}
		})
	}
}
