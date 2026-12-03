package sandboxreport_test

import (
	"context"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/webong/ext/src/cto/sandbox"
	"github.com/webong/workload/oci"
	ocidocker "github.com/webong/workload/oci/docker"
	"github.com/webong/workload/oci/ocitest"
	"github.com/webong/workload/oci/sandboxreport"
)

// A real Docker launch is reported from the daemon's observation and the created
// container, and only then is it sandboxed.
func TestDockerLaunchReport(t *testing.T) {
	if testing.Short() {
		t.Skip("short mode")
	}
	binary := os.Getenv("WORKLOAD_TEST_DOCKER_BINARY")
	if binary == "" {
		binary = "docker"
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	if out, err := exec.CommandContext(ctx, binary, "version", "--format", "{{.Server.Version}}").CombinedOutput(); err != nil {
		t.Skipf("Docker is unavailable: %v: %s", err, strings.TrimSpace(string(out)))
	}
	image := os.Getenv("WORKLOAD_TEST_OCI_IMAGE")
	if image == "" {
		image = "busybox:1.36.1"
	}
	e := ocidocker.New(ocidocker.Config{Binary: binary, Secrets: func(context.Context, string) (string, error) { return "v", nil }})
	obs, err := e.Observe(ctx, oci.ObserveRequest{})
	if err != nil || !obs.Available {
		t.Fatalf("observe: %+v %v", obs, err)
	}
	if _, err := e.Pull(ctx, oci.PullRequest{Image: image}); err != nil {
		t.Skipf("cannot pull %s: %v", image, err)
	}
	memory, pids := int64(32<<20), int64(16)
	spec := oci.ContainerSpec{Name: ocitest.UniqueName(), Image: image, Entrypoint: []string{"sleep"}, Command: []string{"60"},
		Network: "none", ReadOnly: true, Resources: oci.Resources{MemoryBytes: memory, PIDs: pids},
		Secrets: []oci.SecretRef{{Name: "TOKEN", Ref: "test:token"}}, Labels: ocitest.UniqueLabels()}
	policy := sandbox.Policy{Network: sandbox.Network{Mode: sandbox.NetworkNone}, Process: sandbox.ProcessPolicy{Children: true},
		Resources:   sandbox.Resources{MemoryBytes: &memory, Pids: &pids},
		Environment: sandbox.Environment{Secrets: []sandbox.Secret{{Name: "TOKEN", Ref: "test:token"}}}}

	// Before anything runs, the report rests on the observation alone.
	planned, err := sandboxreport.Report(sandboxreport.Input{Observation: obs, Spec: spec, Policy: policy})
	if err != nil {
		if obs.Rootless {
			t.Skipf("rootless daemon without delegated limits: %v", err)
		}
		t.Fatalf("plan: %+v %v", planned, err)
	}
	created, err := e.Create(ctx, oci.CreateRequest{Spec: spec})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = e.Remove(context.Background(), oci.RemoveRequest{ID: created.ID, Force: true}) })
	got, err := e.Inspect(ctx, oci.InspectRequest{ID: created.ID})
	if err != nil {
		t.Fatal(err)
	}
	report, err := sandboxreport.Report(sandboxreport.Input{Observation: obs, Spec: spec, Container: &got.Container, Policy: policy})
	if err != nil || !sandbox.Sandboxed(report) || report.Validate() != nil {
		t.Fatalf("report %+v %v", report, err)
	}
	if report.Boundary != sandbox.Boundary(obs.Boundary) {
		t.Fatalf("boundary %s is not the engine's %s", report.Boundary, obs.Boundary)
	}
}
