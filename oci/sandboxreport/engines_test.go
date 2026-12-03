package sandboxreport_test

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/webong/ext/src/cto/sandbox"
	"github.com/webong/workload/oci"
	"github.com/webong/workload/oci/applecontainer"
	"github.com/webong/workload/oci/podman"
	"github.com/webong/workload/oci/sandboxreport"
)

// answer replies to every CLI call with one fixed output.
type answer string

func (a answer) Run(context.Context, applecontainer.Command) (applecontainer.Result, error) {
	return applecontainer.Result{Stdout: []byte(a)}, nil
}

// Apple Container runs each container in its own virtual machine, so the report's boundary
// is a kernel; it has no no-new-privileges, so child processes stay unenforced.
func TestAppleContainerReportIsAKernelBoundaryWithoutProcessEnforcement(t *testing.T) {
	e := applecontainer.New(applecontainer.Config{Runner: answer(`{"status":"running","apiServerVersion":"1.2.0"}`)})
	obs, err := e.Observe(t.Context(), oci.ObserveRequest{})
	if err != nil || !obs.Available {
		t.Fatalf("observe: %+v %v", obs, err)
	}
	memory, cpu := int64(256<<20), int64(1000)
	spec := oci.ContainerSpec{Name: "app", Image: "busybox:1.36.1", Resources: oci.Resources{MemoryBytes: memory, MilliCPU: cpu}}
	policy := sandbox.Policy{Network: sandbox.Network{Mode: sandbox.NetworkOpen}, Process: sandbox.ProcessPolicy{Children: true},
		Resources: sandbox.Resources{MemoryBytes: &memory, MilliCPU: &cpu}}

	_, err = sandboxreport.Report(sandboxreport.Input{Observation: obs, Spec: spec, Policy: policy})
	if !errors.Is(err, sandbox.ErrUnsupported) {
		t.Fatalf("a launch needing process enforcement was not refused: %v", err)
	}
	report, err := sandboxreport.Report(sandboxreport.Input{Observation: obs, Spec: spec, Policy: policy, AcceptUnenforced: []string{"process"}})
	if err != nil {
		t.Fatalf("report: %+v %v", report, err)
	}
	if report.Boundary != sandbox.Kernel || report.Driver != "apple-container" || !slices.Contains(report.Unenforced, "process") ||
		!slices.Contains(report.Enforced, "resources.memoryBytes") || !slices.Contains(report.Enforced, "resources.milliCpu") {
		t.Fatalf("report: %+v", report)
	}
	if _, err := sandboxreport.Report(sandboxreport.Input{Observation: obs, Spec: spec, Policy: policy, AcceptUnenforced: []string{"process"},
		Accepted: []sandbox.Boundary{sandbox.Container}}); !errors.Is(err, sandbox.ErrDenied) {
		t.Fatalf("a consumer accepting only containers took a kernel boundary: %v", err)
	}
}

// Rootless Podman without a delegated CPU controller reports the CPU bound unenforced.
func TestRootlessPodmanReportsUndelegatedLimitsUnenforced(t *testing.T) {
	info := `{"host":{"arch":"amd64","os":"linux","cgroupVersion":"v2","cgroupControllers":["memory","pids"],"ociRuntime":{"name":"crun"},"security":{"rootless":true}},"version":{"Version":"4.9.3"}}`
	e := podman.New(podman.Config{Runner: answer(info)})
	obs, err := e.Observe(t.Context(), oci.ObserveRequest{})
	if err != nil || !obs.Available {
		t.Fatalf("observe: %+v %v", obs, err)
	}
	memory, cpu := int64(64<<20), int64(500)
	spec := oci.ContainerSpec{Name: "app", Image: "busybox:1.36.1", Network: "none", Resources: oci.Resources{MemoryBytes: memory, MilliCPU: cpu}}
	policy := sandbox.Policy{Network: sandbox.Network{Mode: sandbox.NetworkNone}, Process: sandbox.ProcessPolicy{Children: true},
		Resources: sandbox.Resources{MemoryBytes: &memory, MilliCPU: &cpu}}
	if _, err := sandboxreport.Report(sandboxreport.Input{Observation: obs, Spec: spec, Policy: policy}); !errors.Is(err, sandbox.ErrUnsupported) {
		t.Fatalf("a launch needing an undelegated CPU bound was not refused: %v", err)
	}
	report, err := sandboxreport.Report(sandboxreport.Input{Observation: obs, Spec: spec, Policy: policy, AcceptUnenforced: []string{"resources.milliCpu"}})
	if err != nil || !slices.Contains(report.Unenforced, "resources.milliCpu") || report.Boundary != sandbox.Container ||
		!slices.Contains(report.Enforced, "process") || !slices.Contains(report.Enforced, "network.none") {
		t.Fatalf("report: %+v %v", report, err)
	}
}
