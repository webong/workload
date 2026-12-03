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
	ocidocker "github.com/webong/workload/oci/docker"
)

// These tests need only a reachable Docker daemon and a pullable busybox image; they skip
// otherwise. WORKLOAD_TEST_DOCKER_BINARY and WORKLOAD_TEST_DOCKER_CONTEXT select the CLI.

func restartDockerConfig(t *testing.T) workload.DockerDriverConfig {
	t.Helper()
	if testing.Short() {
		t.Skip("short mode")
	}
	binary := os.Getenv("WORKLOAD_TEST_DOCKER_BINARY")
	if binary == "" {
		binary = "docker"
	}
	c := workload.DockerDriverConfig{NodeID: uniqueID(), TargetID: uniqueID(), Binary: binary, Context: os.Getenv("WORKLOAD_TEST_DOCKER_CONTEXT"),
		PublishHost: "127.0.0.1", StartTimeout: 90 * time.Second, StopTimeout: 30 * time.Second}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	engine := ocidocker.New(ocidocker.Config{Binary: c.Binary, Context: c.Context})
	obs, err := engine.Observe(ctx, oci.ObserveRequest{})
	if err != nil || !obs.Available {
		t.Skipf("Docker is unavailable: %v %s", err, obs.Error)
	}
	if _, err := engine.Pull(ctx, oci.PullRequest{Image: restartImage()}); err != nil {
		t.Skipf("the test image cannot be pulled: %v", err)
	}
	return c
}

func restartImage() string {
	if i := os.Getenv("WORKLOAD_TEST_OCI_IMAGE"); i != "" {
		return i
	}
	return "busybox:1.36.1"
}

// httpDefinition serves busybox httpd on a named endpoint.
type httpDefinition struct{}

func (httpDefinition) Type() string                                        { return "restart-http" }
func (httpDefinition) Supports(driver string) bool                         { return driver == workload.DriverDocker }
func (httpDefinition) Validate(ctx context.Context, _ workload.Spec) error { return ctx.Err() }
func (httpDefinition) Prepare(ctx context.Context, s workload.Spec, _ workload.Placement) (workload.LaunchSpec, error) {
	// As PID 1, httpd would ignore SIGTERM; the shell exits on it so stops are prompt.
	return workload.LaunchSpec{Image: restartImage(), Executable: "sh", Arguments: []string{"-c", "trap 'exit 0' TERM; httpd -f -p 8080 & wait $!"},
		Endpoints: []workload.EndpointSpec{{Name: "http", Port: 8080}}, Limits: workload.ResourceLimits{MemoryBytes: 64 << 20, PIDs: 64}}, ctx.Err()
}

type dockerContainerState struct {
	ID    string
	State struct{ Running bool }
}

// assignmentContainers lists every container, running or not, that carries the assignment.
func assignmentContainers(t *testing.T, c workload.DockerDriverConfig, assignment string) []dockerContainerState {
	t.Helper()
	// Not t.Context: cleanups call this after the test's context is canceled.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	args := []string{"ps", "--all", "--quiet", "--no-trunc", "--filter", "label=workload.provisioning.instance=" + assignment}
	if c.Context != "" {
		args = append([]string{"--context", c.Context}, args...)
	}
	out, err := exec.CommandContext(ctx, c.Binary, args...).CombinedOutput()
	if err != nil {
		t.Fatalf("docker ps: %v: %s", err, out)
	}
	var states []dockerContainerState
	for _, id := range strings.Fields(string(out)) {
		inspect := []string{"container", "inspect", "--format", "{{json .}}", id}
		if c.Context != "" {
			inspect = append([]string{"--context", c.Context}, inspect...)
		}
		raw, err := exec.CommandContext(ctx, c.Binary, inspect...).Output()
		if err != nil {
			continue // removed between listing and inspection
		}
		var s dockerContainerState
		if err := json.Unmarshal(raw, &s); err != nil {
			t.Fatal(err)
		}
		states = append(states, s)
	}
	return states
}

func dockerRun(t *testing.T, c workload.DockerDriverConfig, args ...string) {
	t.Helper()
	if c.Context != "" {
		args = append([]string{"--context", c.Context}, args...)
	}
	if out, err := exec.CommandContext(t.Context(), c.Binary, args...).CombinedOutput(); err != nil {
		t.Fatalf("docker %s: %v: %s", strings.Join(args, " "), err, out)
	}
}

func readyEndpoint(m *workload.Manager, assignment string) (workload.Endpoint, bool) {
	for _, r := range m.Status() {
		if r.AssignmentID == assignment && r.State == "running" && len(r.Endpoints) == 1 {
			return r.Endpoints[0], true
		}
	}
	return workload.Endpoint{}, false
}

// A container that exits is relaunched by the manager, and at no observed moment does the
// assignment own more than one container.
func TestDockerRestartAfterExitCreatesNoDuplicates(t *testing.T) {
	c := restartDockerConfig(t)
	driver, err := workload.NewDockerDriver(c)
	if err != nil {
		t.Fatal(err)
	}
	m, err := workload.NewManager(workload.Options{NodeID: c.NodeID, Drivers: map[string]workload.Driver{workload.DriverDocker: driver},
		Definitions: []workload.Definition{httpDefinition{}}, PollInterval: 100 * time.Millisecond, StartTimeout: 90 * time.Second, StopTimeout: 30 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	spec := workload.Spec{ID: uniqueID(), AssignmentID: uniqueID(), Type: "restart-http", Driver: workload.DriverDocker,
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
		if left := assignmentContainers(t, c, spec.AssignmentID); len(left) != 0 {
			t.Errorf("confirmed stop left containers: %+v", left)
		}
	})

	// waitRunning samples the assignment's containers until one runs and the manager
	// reports it ready, failing as soon as two exist at once.
	waitRunning := func(not string) string {
		t.Helper()
		deadline := time.Now().Add(2 * time.Minute)
		for time.Now().Before(deadline) {
			states := assignmentContainers(t, c, spec.AssignmentID)
			if len(states) > 1 {
				t.Fatalf("assignment owns %d containers at once: %+v", len(states), states)
			}
			if _, ready := readyEndpoint(m, spec.AssignmentID); ready && len(states) == 1 && states[0].State.Running && states[0].ID != not {
				return states[0].ID
			}
			time.Sleep(50 * time.Millisecond)
		}
		t.Fatalf("assignment never became ready; status %+v", m.Status())
		return ""
	}

	first := waitRunning("")
	previous := first
	for range 2 {
		dockerRun(t, c, "kill", previous)
		next := waitRunning(previous)
		states := assignmentContainers(t, c, spec.AssignmentID)
		if len(states) != 1 || states[0].ID != next {
			t.Fatalf("after restart: %+v", states)
		}
		previous = next
	}
}

// A new controller adopts the running container, and replaces an exited one, without
// ever leaving two containers for the assignment.
func TestDockerControllerRestartAdoptsWithoutDuplicates(t *testing.T) {
	c := restartDockerConfig(t)
	spec := workload.Spec{ID: uniqueID(), AssignmentID: uniqueID(), Type: "restart-http", Driver: workload.DriverDocker,
		DesiredState: workload.DesiredRunning, Revision: 1, Configuration: json.RawMessage(`{}`), LeaseUntil: time.Now().Add(10 * time.Minute)}
	newDriver := func() *workload.DockerDriver {
		d, err := workload.NewDockerDriver(c)
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	first, err := newDriver().Start(t.Context(), spec, httpDefinition{})
	cleanupProcess(t, first)
	if err != nil {
		t.Fatal(err)
	}
	before := assignmentContainers(t, c, spec.AssignmentID)
	if len(before) != 1 {
		t.Fatalf("first start: %+v", before)
	}

	restarted := newDriver()
	if err := restarted.PrepareDesired(t.Context(), map[string]workload.Spec{spec.AssignmentID: spec}); err != nil {
		t.Fatal(err)
	}
	adopted, err := restarted.Start(t.Context(), spec, httpDefinition{})
	cleanupProcess(t, adopted)
	if err != nil {
		t.Fatal(err)
	}
	after := assignmentContainers(t, c, spec.AssignmentID)
	if len(after) != 1 || after[0].ID != before[0].ID || adopted.PID() != first.PID() {
		t.Fatalf("restart did not adopt: before %+v after %+v", before, after)
	}

	// The container exits while no controller is watching; the next controller replaces it.
	dockerRun(t, c, "stop", "--time", "1", before[0].ID)
	replaced, err := newDriver().Start(t.Context(), spec, httpDefinition{})
	cleanupProcess(t, replaced)
	if err != nil {
		t.Fatal(err)
	}
	final := assignmentContainers(t, c, spec.AssignmentID)
	if len(final) != 1 || final[0].ID == before[0].ID || !final[0].State.Running {
		t.Fatalf("exited container was not replaced exactly once: %+v", final)
	}
	assertStopped(t, replaced)
	if left := assignmentContainers(t, c, spec.AssignmentID); len(left) != 0 {
		t.Fatalf("confirmed stop left containers: %+v", left)
	}
}
