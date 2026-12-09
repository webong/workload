package workload

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/webong/workload/oci"
	"github.com/webong/workload/oci/ocifake"
)

func testEngineDriver(t *testing.T, engine oci.Engine, driver string) *EngineDriver {
	t.Helper()
	d, err := NewEngineDriver(EngineDriverConfig{Engine: engine, Driver: driver, NodeID: "node-a", PublishHost: "127.0.0.1",
		StartTimeout: time.Second, StopTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func engineSpec(driver string) Spec {
	s := validSpec()
	s.Driver = driver
	return s
}

func TestEngineDriverRequiresItsSettings(t *testing.T) {
	engine := ocifake.New(ocifake.Config{})
	for name, c := range map[string]EngineDriverConfig{
		"engine":  {Driver: DriverPodman, NodeID: "n", PublishHost: "127.0.0.1", StartTimeout: time.Second, StopTimeout: time.Second},
		"driver":  {Engine: engine, NodeID: "n", PublishHost: "127.0.0.1", StartTimeout: time.Second, StopTimeout: time.Second},
		"node":    {Engine: engine, Driver: DriverPodman, PublishHost: "127.0.0.1", StartTimeout: time.Second, StopTimeout: time.Second},
		"publish": {Engine: engine, Driver: DriverPodman, NodeID: "n", StartTimeout: time.Second, StopTimeout: time.Second},
		"timeout": {Engine: engine, Driver: DriverPodman, NodeID: "n", PublishHost: "127.0.0.1"},
	} {
		if _, err := NewEngineDriver(c); err == nil {
			t.Errorf("a driver without its %s was accepted", name)
		}
	}
	d := testEngineDriver(t, engine, DriverPodman)
	if _, err := d.Start(t.Context(), engineSpec(DriverDocker), recoveryDefinition()); err == nil || engine.Created() != 0 {
		t.Fatalf("a driver ran an assignment for another driver: %v", err)
	}
}

// An EngineDriver adopts its own container, replaces a stale one exactly once, removes
// undesired ones, and stops only with confirmation.
func TestEngineDriverAdoptsReplacesAndStops(t *testing.T) {
	engine := ocifake.New(ocifake.Config{PublishContainerPorts: true})
	s := engineSpec(DriverPodman)
	definition := recoveryDefinition()
	var placed []string
	prepared := &placementRecorder{recoveryWorkload: definition, drivers: &placed}
	first, err := testEngineDriver(t, engine, DriverPodman).Start(t.Context(), s, prepared)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(placed, []string{DriverPodman}) {
		t.Fatalf("definitions were prepared for %v", placed)
	}
	restarted := testEngineDriver(t, engine, DriverPodman)
	if err := restarted.PrepareDesired(t.Context(), map[string]Spec{s.AssignmentID: s}); err != nil {
		t.Fatal(err)
	}
	adopted, err := restarted.Start(t.Context(), s, definition)
	if err != nil || engine.Created() != 1 || adopted.PID() != first.PID() {
		t.Fatalf("a matching container was not adopted: created %d, %v", engine.Created(), err)
	}
	s.Revision++
	replaced, err := testEngineDriver(t, engine, DriverPodman).Start(t.Context(), s, definition)
	if err != nil || engine.Created() != 2 || len(engine.IDs()) != 1 {
		t.Fatalf("a stale container was not replaced exactly once: created %d, live %d, %v", engine.Created(), len(engine.IDs()), err)
	}
	engine.IgnoreStop(true)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := replaced.Stop(ctx); err == nil {
		t.Fatal("a stop the engine did not confirm was reported")
	}
	select {
	case <-replaced.Done():
		t.Fatal("Done closed while termination was unconfirmed")
	default:
	}
	engine.IgnoreStop(false)
	stopTestProcess(t, replaced)
	if len(engine.IDs()) != 0 {
		t.Fatalf("confirmed stop left containers: %v", engine.IDs())
	}
	if _, err := testEngineDriver(t, engine, DriverPodman).Start(t.Context(), s, definition); err != nil {
		t.Fatal(err)
	}
	if err := testEngineDriver(t, engine, DriverPodman).PrepareDesired(t.Context(), nil); err != nil || len(engine.IDs()) != 0 {
		t.Fatalf("an undesired container was kept: %v %v", engine.IDs(), err)
	}
}

// A launch option the engine does not declare is refused before anything is created.
func TestEngineDriverRefusesWhatTheEngineDoesNotDeclare(t *testing.T) {
	caps := slices.DeleteFunc(slices.Clone(ocifake.AllCapabilities), func(c oci.Capability) bool { return c == oci.CapPIDsLimit })
	engine := ocifake.New(ocifake.Config{Capabilities: caps})
	definition := recoveryDefinition()
	definition.launch.Limits.PIDs = 64
	p, err := testEngineDriver(t, engine, DriverAppleContainer).Start(t.Context(), engineSpec(DriverAppleContainer), definition)
	if !oci.IsUnsupported(err) || p != nil || engine.Created() != 0 {
		t.Fatalf("an undeclared PID limit: process %v, created %d, %v", p, engine.Created(), err)
	}
}

// DockerDriver and EngineDriver name and label an assignment's container the same way,
// so switching between them replaces the container rather than adding a second.
func TestEngineDriverNeverDuplicatesADockerDriverContainer(t *testing.T) {
	engine := ocifake.New(ocifake.Config{PublishContainerPorts: true})
	docker, err := newDockerDriver(DockerDriverConfig{Binary: "docker", NodeID: "node-a", PublishHost: "127.0.0.1", StartTimeout: time.Second, StopTimeout: time.Second}, engine)
	if err != nil {
		t.Fatal(err)
	}
	s := engineSpec(DriverDocker)
	if _, err := docker.Start(t.Context(), s, recoveryDefinition()); err != nil {
		t.Fatal(err)
	}
	p, err := testEngineDriver(t, engine, DriverDocker).Start(t.Context(), s, recoveryDefinition())
	if err != nil || len(engine.IDs()) != 1 || engine.Created() != 2 {
		t.Fatalf("switching drivers: live %d, created %d, %v", len(engine.IDs()), engine.Created(), err)
	}
	stopTestProcess(t, p)
}

// Containers started by earlier versions are adopted only while their names, labels and
// fingerprints stay the same; these values, computed with v0.4.0, pin them.
func TestDockerDriverIdentityIsStable(t *testing.T) {
	c := DockerDriverConfig{Binary: "docker", NodeID: "node-a", TargetID: "target-a", PublishHost: "127.0.0.1", StartTimeout: time.Second, StopTimeout: time.Second}
	s := engineSpec(DriverDocker)
	launch := recoveryDefinition().launch
	fingerprint, err := dockerFingerprint(c, s, launch)
	if err != nil {
		t.Fatal(err)
	}
	name := runtimeResourceName(identityKey(c.NodeID, c.TargetID, s.AssignmentID))
	spec, err := dockerContainerSpec(c, s, name, fingerprint, launch)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{
		"name":              "wl-2d4298ecac559c79a41ca1606d81810f0a8386f624042b9784eeecb4",
		"fingerprint":       "36887975b8924a30efe333a43756b269c1c5a7554d29e1d656f733bd",
		dockerLabelNode:     "66570ff05a2074043084d4aca94293ef067530dde94ff4e92b8d8459",
		dockerLabelTarget:   "272847e37a778e5a559a9d39a039350d544051b28227f016a5f4248f",
		dockerLabelInstance: s.AssignmentID,
	}
	got := map[string]string{"name": name, "fingerprint": fingerprint, dockerLabelNode: spec.Labels[dockerLabelNode],
		dockerLabelTarget: spec.Labels[dockerLabelTarget], dockerLabelInstance: spec.Labels[dockerLabelInstance]}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("%s = %q, want %q", k, got[k], v)
		}
	}
}

type placementRecorder struct {
	*recoveryWorkload
	drivers *[]string
}

func (p *placementRecorder) Prepare(ctx context.Context, s Spec, placement Placement) (LaunchSpec, error) {
	*p.drivers = append(*p.drivers, placement.Driver)
	return p.recoveryWorkload.Prepare(ctx, s, placement)
}
