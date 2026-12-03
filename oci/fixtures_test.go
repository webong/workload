package oci_test

import (
	"encoding/json"
	"errors"
	"os"
	"testing"

	"github.com/webong/workload/oci"
)

type validationFixtures struct {
	Contract string `json:"contract"`
	Images   []struct {
		Ref   string   `json:"ref"`
		Error oci.Code `json:"error"`
	} `json:"images"`
	Containers []struct {
		Name  string            `json:"name"`
		Spec  oci.ContainerSpec `json:"spec"`
		Error oci.Code          `json:"error"`
		Field string            `json:"field"`
	} `json:"containers"`
}

func TestValidationFixtures(t *testing.T) {
	b, err := os.ReadFile("testdata/v1/validation.json")
	if err != nil {
		t.Fatal(err)
	}
	var f validationFixtures
	if err := json.Unmarshal(b, &f); err != nil {
		t.Fatal(err)
	}
	if f.Contract != oci.Version || len(f.Images) == 0 || len(f.Containers) == 0 {
		t.Fatalf("fixtures are for %q", f.Contract)
	}
	for _, c := range f.Images {
		if got := oci.CodeOf(oci.ValidateImageRef(c.Ref)); got != c.Error {
			t.Errorf("image %q: code %q, want %q", c.Ref, got, c.Error)
		}
	}
	for _, c := range f.Containers {
		err := oci.CreateRequest{Version: oci.Version, Spec: c.Spec}.Validate()
		if got := oci.CodeOf(err); got != c.Error {
			t.Errorf("%s: code %q, want %q (%v)", c.Name, got, c.Error, err)
			continue
		}
		var e *oci.Error
		if c.Field != "" && (!errors.As(err, &e) || e.Field != c.Field || e.Op != oci.OpCreate) {
			t.Errorf("%s: error %v, want field %q", c.Name, err, c.Field)
		}
	}
}

func TestErrorsNeverCarryEnvironmentValues(t *testing.T) {
	secret := "hunter2-\x00"
	err := oci.ContainerSpec{Name: "a", Image: "a", Environment: []oci.EnvVar{{Name: "P", Value: secret}}}.Validate()
	if err == nil || contains(err.Error(), "hunter2") {
		t.Fatalf("error leaks a value: %v", err)
	}
}

func contains(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}

func TestMatchesComparesDigestsNotValues(t *testing.T) {
	spec := oci.ContainerSpec{Name: "a", Image: "app:1", Entrypoint: []string{"/app", "--x"}, Command: []string{"serve"},
		Environment: []oci.EnvVar{{Name: "MODE", Value: "one"}}, Secrets: []oci.SecretRef{{Name: "TOKEN", Ref: "r"}},
		Resources: oci.Resources{MemoryBytes: 1 << 20}}
	c := oci.Container{Image: "app:1", Entrypoint: []string{"/app"}, Command: []string{"--x", "serve"},
		EnvDigests: map[string]string{"MODE": oci.EnvDigest("one"), "TOKEN": oci.EnvDigest("anything")},
		Resources:  oci.Resources{MemoryBytes: 1 << 20}}
	if !c.Matches(spec) {
		t.Fatal("matching container rejected")
	}
	for name, change := range map[string]func(*oci.Container){
		"env":     func(c *oci.Container) { c.EnvDigests = map[string]string{"MODE": oci.EnvDigest("two"), "TOKEN": "x"} },
		"secret":  func(c *oci.Container) { c.EnvDigests = map[string]string{"MODE": oci.EnvDigest("one")} },
		"command": func(c *oci.Container) { c.Command = []string{"serve"} },
		"image":   func(c *oci.Container) { c.Image = "app:2" },
		"memory":  func(c *oci.Container) { c.Resources.MemoryBytes = 0 },
		"rootfs":  func(c *oci.Container) { c.ReadOnly = true },
	} {
		changed := c
		change(&changed)
		if changed.Matches(spec) {
			t.Errorf("%s change was not detected", name)
		}
	}
}

func TestRequiredCapabilitiesAreRefusedWhenUndeclared(t *testing.T) {
	spec := oci.ContainerSpec{Name: "a", Image: "app:1", Network: "none", ReadOnly: true,
		Mounts: []oci.Mount{{Type: oci.MountTmpfs, Target: "/t"}}, Resources: oci.Resources{PIDs: 1}}
	obs := oci.Observation{Available: true, Capabilities: []oci.Capability{oci.CapContainer, oci.CapNetworkNone, oci.CapMountTmpfs, oci.CapPIDsLimit}}
	if err := oci.CheckSupported(obs, spec); !oci.IsUnsupported(err) {
		t.Fatalf("read-only root was not refused: %v", err)
	}
	obs.Capabilities = append(obs.Capabilities, oci.CapReadOnlyRootFS)
	if err := oci.CheckSupported(obs, spec); err != nil {
		t.Fatal(err)
	}
	obs.Available = false
	if err := oci.CheckSupported(obs, spec); oci.CodeOf(err) != oci.CodeUnavailable {
		t.Fatalf("an unavailable engine: %v", err)
	}
}
