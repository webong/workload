package oci_test

import (
	"context"
	"testing"

	"github.com/webong/workload/oci"
	"github.com/webong/workload/oci/applecontainer"
	"github.com/webong/workload/oci/ocifake"
	"github.com/webong/workload/oci/podman"
)

func observation() oci.Observation {
	return oci.Observation{Version: oci.Version, Available: true, Engine: "test", Boundary: oci.BoundaryContainer,
		Capabilities: []oci.Capability{oci.CapContainer, oci.CapNoNewPrivileges},
		Enforcement: map[string]oci.Enforcement{
			"network.none":          {Enforced: true},
			"resources.memoryBytes": {Enforced: true},
			"resources.milliCpu":    {Reason: "permission"},
			"process":               {Reason: oci.ReasonUnsupported},
		}}
}

func TestEnforcementComesFromTheObservation(t *testing.T) {
	obs := observation()
	spec := oci.ContainerSpec{Name: "a", Image: "app:1", Network: "none", Resources: oci.Resources{MemoryBytes: 64 << 20, MilliCPU: 500}}
	e, err := oci.EnforcementFor(obs, spec, nil)
	if err != nil {
		t.Fatal(err)
	}
	if e.Boundary != oci.BoundaryContainer || e.Engine != "test" {
		t.Fatalf("enforcement %+v", e)
	}
	// Asking for a CPU limit does not make it enforced.
	if c := e.Classes["resources.milliCpu"]; c.Enforced || c.Reason != "permission" {
		t.Fatalf("milliCpu %+v", c)
	}
	if !e.Classes["network.none"].Enforced || !e.Classes["resources.memoryBytes"].Enforced {
		t.Fatalf("classes %+v", e.Classes)
	}
	// no-new-privileges is what makes process enforced.
	if !e.Classes["process"].Enforced {
		t.Fatalf("process %+v", e.Classes["process"])
	}
	obs.Capabilities = []oci.Capability{oci.CapContainer}
	if e, _ := oci.EnforcementFor(obs, spec, nil); e.Classes["process"].Enforced {
		t.Fatal("process enforced without no-new-privileges")
	}
	// The result does not share the observation's map.
	e.Classes["network.none"] = oci.Enforcement{}
	if !obs.Enforcement["network.none"].Enforced {
		t.Fatal("EnforcementFor wrote through to the observation")
	}
}

func TestEnforcementRefusesAnUnusableObservation(t *testing.T) {
	obs := observation()
	obs.Available = false
	if _, err := oci.EnforcementFor(obs, oci.ContainerSpec{}, nil); oci.CodeOf(err) != oci.CodeUnavailable {
		t.Fatalf("unavailable engine: %v", err)
	}
	obs = observation()
	obs.Boundary = ""
	if _, err := oci.EnforcementFor(obs, oci.ContainerSpec{}, nil); oci.CodeOf(err) != oci.CodeInvalid {
		t.Fatalf("no boundary: %v", err)
	}
}

// A setting the created container does not show is unenforced, whatever the engine claims.
func TestCreatedContainerMustShowEachSetting(t *testing.T) {
	spec := oci.ContainerSpec{Name: "a", Image: "app:1", Network: "none",
		Resources: oci.Resources{MemoryBytes: 64 << 20, MilliCPU: 500, PIDs: 32},
		Devices:   []oci.Device{{Source: "/dev/fuse"}},
		Mounts:    []oci.Mount{{Type: oci.MountBind, Source: "/srv/in", Target: "/in", ReadOnly: true}}}
	shown := oci.Container{Network: "none", Resources: spec.Resources, Devices: spec.Devices, Mounts: spec.Mounts}
	for _, tc := range []struct {
		class  string
		change func(*oci.Container)
	}{
		{"", func(*oci.Container) {}},
		{"resources.memoryBytes", func(c *oci.Container) { c.Resources.MemoryBytes = 0 }},
		{"resources.milliCpu", func(c *oci.Container) { c.Resources.MilliCPU = 1000 }},
		{"resources.pids", func(c *oci.Container) { c.Resources.PIDs = 0 }},
		{"network.none", func(c *oci.Container) { c.Network = "bridge" }},
		{"devices", func(c *oci.Container) { c.Devices = append(c.Devices, oci.Device{Source: "/dev/kvm"}) }},
		{"filesystem", func(c *oci.Container) {
			c.Mounts = []oci.Mount{{Type: oci.MountBind, Source: "/srv/in", Target: "/in", ReadOnly: false}}
		}},
	} {
		c := shown
		c.Mounts = append([]oci.Mount(nil), shown.Mounts...)
		c.Devices = append([]oci.Device(nil), shown.Devices...)
		tc.change(&c)
		obs := observation()
		for _, class := range []string{"resources.milliCpu", "resources.pids", "devices", "filesystem"} {
			obs.Enforcement[class] = oci.Enforcement{Enforced: true}
		}
		e, err := oci.EnforcementFor(obs, spec, &c)
		if err != nil {
			t.Fatal(err)
		}
		for class, v := range e.Classes {
			if class == "process" {
				continue
			}
			if want := class != tc.class; v.Enforced != want {
				t.Errorf("container changing %q: %s enforced=%v", tc.class, class, v.Enforced)
			}
		}
	}
}

// answer replies to every CLI call with one fixed output.
type answer string

func (a answer) Run(context.Context, applecontainer.Command) (applecontainer.Result, error) {
	return applecontainer.Result{Stdout: []byte(a)}, nil
}

// Apple Container runs each container in its own virtual machine, so its boundary is a
// kernel; it has no no-new-privileges, so child processes stay unenforced.
func TestAppleContainerIsAKernelBoundaryWithoutProcessEnforcement(t *testing.T) {
	e := applecontainer.New(applecontainer.Config{Runner: answer(`{"status":"running","apiServerVersion":"1.2.0"}`)})
	obs, err := e.Observe(t.Context(), oci.ObserveRequest{})
	if err != nil || !obs.Available {
		t.Fatalf("observe: %+v %v", obs, err)
	}
	spec := oci.ContainerSpec{Name: "app", Image: "busybox:1.36.1", Resources: oci.Resources{MemoryBytes: 256 << 20, MilliCPU: 1000}}
	got, err := oci.EnforcementFor(obs, spec, nil)
	if err != nil || got.Boundary != oci.BoundaryKernel || got.Engine != "apple-container" || got.Classes["process"].Enforced ||
		!got.Classes["resources.memoryBytes"].Enforced || !got.Classes["resources.milliCpu"].Enforced {
		t.Fatalf("enforcement %+v %v", got, err)
	}
}

// Rootless Podman without a delegated CPU controller leaves the CPU bound unenforced.
func TestRootlessPodmanLeavesUndelegatedLimitsUnenforced(t *testing.T) {
	info := `{"host":{"arch":"amd64","os":"linux","cgroupVersion":"v2","cgroupControllers":["memory","pids"],"ociRuntime":{"name":"crun"},"security":{"rootless":true}},"version":{"Version":"4.9.3"}}`
	obs, err := podman.New(podman.Config{Runner: answer(info)}).Observe(t.Context(), oci.ObserveRequest{})
	if err != nil || !obs.Available {
		t.Fatalf("observe: %+v %v", obs, err)
	}
	spec := oci.ContainerSpec{Name: "app", Image: "busybox:1.36.1", Network: "none", Resources: oci.Resources{MemoryBytes: 64 << 20, MilliCPU: 500}}
	got, err := oci.EnforcementFor(obs, spec, nil)
	if err != nil || got.Boundary != oci.BoundaryContainer || got.Classes["resources.milliCpu"].Enforced ||
		!got.Classes["resources.memoryBytes"].Enforced || !got.Classes["process"].Enforced || !got.Classes["network.none"].Enforced {
		t.Fatalf("enforcement %+v %v", got, err)
	}
}

func TestFakeEngineEnforcement(t *testing.T) {
	obs, err := ocifake.New(ocifake.Config{}).Observe(t.Context(), oci.ObserveRequest{})
	if err != nil {
		t.Fatal(err)
	}
	got, err := oci.EnforcementFor(obs, oci.ContainerSpec{Name: "a", Image: "app:1", Network: "none"}, nil)
	if err != nil || got.Boundary != oci.BoundaryContainer || !got.Classes["process"].Enforced || !got.Classes["network.none"].Enforced {
		t.Fatalf("enforcement %+v %v", got, err)
	}
}
