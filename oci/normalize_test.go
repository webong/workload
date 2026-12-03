package oci_test

import (
	"testing"

	"github.com/webong/workload/oci"
)

func TestNormalizeImage(t *testing.T) {
	digest := "sha256:" + "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	for in, want := range map[string]string{
		"busybox":                               "docker.io/library/busybox:latest",
		"busybox:1.36.1":                        "docker.io/library/busybox:1.36.1",
		"docker.io/busybox:1.36.1":              "docker.io/library/busybox:1.36.1",
		"docker.io/library/busybox:1.36.1":      "docker.io/library/busybox:1.36.1",
		"acme/app":                              "docker.io/acme/app:latest",
		"ghcr.io/acme/app:2":                    "ghcr.io/acme/app:2",
		"localhost/app":                         "localhost/app:latest",
		"registry.local:5000/app":               "registry.local:5000/app:latest",
		"registry.local:5000/app:3":             "registry.local:5000/app:3",
		"busybox@" + digest:                     "docker.io/library/busybox@" + digest,
		"quay.io/podman/hello:latest@" + digest: "quay.io/podman/hello:latest@" + digest,
	} {
		if got := oci.NormalizeImage(in); got != want {
			t.Errorf("NormalizeImage(%q) = %q, want %q", in, got, want)
		}
	}
	c := oci.Container{Image: "docker.io/library/busybox:1.36.1"}
	if !c.Matches(oci.ContainerSpec{Image: "busybox:1.36.1"}) || c.Matches(oci.ContainerSpec{Image: "busybox:1.37"}) {
		t.Fatal("Matches does not compare normalized references")
	}
}
