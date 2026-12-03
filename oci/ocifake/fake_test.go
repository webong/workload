package ocifake_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/webong/workload/oci"
	"github.com/webong/workload/oci/ocifake"
	"github.com/webong/workload/oci/ocitest"
)

func harness(newEngine func() oci.Engine) ocitest.Harness {
	return ocitest.Harness{
		New:           func(*testing.T) oci.Engine { return newEngine() },
		Image:         "registry.example/app:1",
		Entrypoint:    []string{"/app"},
		Command:       []string{"serve"},
		ContainerPort: 8080,
		Pull:          "registry.example/app:1",
		ExecCommand:   []string{"echo", "hi"},
		ExecOutput:    "hi\n",
		Timeout:       10 * time.Second,
	}
}

func execEcho(_ string, command []string) (int, []byte, []byte) {
	if len(command) == 2 && command[0] == "echo" {
		return 0, []byte(command[1] + "\n"), nil
	}
	return 127, nil, []byte("not found\n")
}

func TestFakeConformance(t *testing.T) {
	ocitest.Run(t, harness(func() oci.Engine { return ocifake.New(ocifake.Config{Exec: execEcho}) }))
}

func TestCoreOnlyFakeConformance(t *testing.T) {
	ocitest.Run(t, harness(func() oci.Engine { return ocifake.Core(ocifake.New(ocifake.Config{Exec: execEcho})) }))
}

func TestReducedFakeConformance(t *testing.T) {
	ocitest.Run(t, harness(func() oci.Engine {
		return ocifake.New(ocifake.Config{Exec: execEcho, Capabilities: []oci.Capability{
			oci.CapImagePull, oci.CapContainer, oci.CapLogs, oci.CapExec, oci.CapPortPublish,
			oci.CapNetwork, oci.CapVolume, oci.CapStats, oci.CapEvents,
		}})
	}))
}

func TestLostCreateResponseLeavesAFindableContainer(t *testing.T) {
	e := ocifake.New(ocifake.Config{})
	e.LoseCreateResponse(true)
	labels := ocitest.UniqueLabels()
	_, err := e.Create(t.Context(), oci.CreateRequest{Spec: oci.ContainerSpec{Name: "lost", Image: "app:1", Labels: labels}})
	if err == nil {
		t.Fatal("a lost response was reported as success")
	}
	res, err := e.List(t.Context(), oci.ListRequest{Name: "lost", Labels: labels})
	if err != nil || len(res.Containers) != 1 {
		t.Fatalf("the created container is not findable: %+v %v", res, err)
	}
}

func TestHeldOperationEndsWithItsContext(t *testing.T) {
	e := ocifake.New(ocifake.Config{})
	release := e.Hold(oci.OpInspect)
	defer release()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	_, err := e.Inspect(ctx, oci.InspectRequest{ID: "x"})
	if oci.CodeOf(err) != oci.CodeCanceled {
		t.Fatalf("held inspect: %v", err)
	}
}

func TestIgnoredStopIsNotConfirmed(t *testing.T) {
	e := ocifake.New(ocifake.Config{})
	c, err := e.Create(t.Context(), oci.CreateRequest{Spec: oci.ContainerSpec{Name: "keep", Image: "app:1", Labels: ocitest.UniqueLabels()}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.Start(t.Context(), oci.StartRequest{ID: c.ID}); err != nil {
		t.Fatal(err)
	}
	e.IgnoreStop(true)
	res, err := e.Stop(t.Context(), oci.StopRequest{ID: c.ID})
	if err != nil || res.Stopped {
		t.Fatalf("a stop that did not stop was confirmed: %+v %v", res, err)
	}
}

func TestSelectUsesDeclaredCapabilitiesOnly(t *testing.T) {
	unavailable := ocifake.New(ocifake.Config{Unavailable: true})
	core := ocifake.Core(ocifake.New(ocifake.Config{}))
	full := ocifake.New(ocifake.Config{})
	broken := ocifake.New(ocifake.Config{})
	broken.Fail(oci.OpObserve, errors.New("boom"))
	got, obs, err := oci.Select(t.Context(), []oci.Engine{unavailable, broken, core, full}, oci.CapContainer, oci.CapStats)
	if err != nil || got != full || !obs.Has(oci.CapStats) {
		t.Fatalf("select chose %v (%v)", got, err)
	}
	got, _, err = oci.Select(t.Context(), []oci.Engine{unavailable, core, full}, oci.CapContainer)
	if err != nil || got != core {
		t.Fatalf("select did not keep engine order: %v", err)
	}
	_, _, err = oci.Select(t.Context(), []oci.Engine{unavailable, core}, oci.CapEvents)
	if oci.CodeOf(err) != oci.CodeUnsupported {
		t.Fatalf("select without a match: %v", err)
	}
}
