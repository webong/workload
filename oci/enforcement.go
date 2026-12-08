package oci

import "slices"

// The boundaries an engine can report.
const (
	BoundaryContainer = "container"
	BoundaryKernel    = "kernel" // a userspace or guest kernel, such as gVisor or a VM
)

// ReasonUnsupported is the reason a class is unenforced when the engine cannot enforce it.
const ReasonUnsupported = "unsupported"

// LaunchEnforcement is what an engine enforces for one launch: its boundary and, for each
// sandbox class, whether it is enforced. Class names and reasons are those of
// Observation.Enforcement.
//
// It states only what the engine does. Applying a consumer's policy to it, such as
// accepted boundaries, grants and refusals, belongs to the consumer.
type LaunchEnforcement struct {
	Boundary string                 `json:"boundary"`
	Engine   string                 `json:"engine"`
	Classes  map[string]Enforcement `json:"classes"`
}

// EnforcementFor returns what the engine enforces for a launch. The boundary and every
// enforced class come from the observation; the launch spec never makes a class enforced.
//
// The "process" class is enforced when the engine declares no-new-privileges: a
// container's child processes cannot gain privileges. A container can never deny child
// processes, so a consumer whose policy forbids them must treat that as refused.
//
// When created is the container as the engine reports it after create, any setting of the
// spec that it does not show is unenforced: a memory, CPU or PID limit the engine dropped,
// a network other than "none", or a device or bind mount the spec did not ask for.
//
// It returns CodeUnavailable for an unavailable engine and CodeInvalid when the
// observation names no boundary.
func EnforcementFor(obs Observation, spec ContainerSpec, created *Container) (LaunchEnforcement, error) {
	if !obs.Available {
		return LaunchEnforcement{}, &Error{Code: CodeUnavailable, Op: OpObserve, Msg: "engine is unavailable"}
	}
	if obs.Boundary != BoundaryContainer && obs.Boundary != BoundaryKernel {
		return LaunchEnforcement{}, &Error{Code: CodeInvalid, Op: OpObserve, Field: "boundary", Msg: "observation names no engine boundary"}
	}
	e := LaunchEnforcement{Boundary: obs.Boundary, Engine: obs.Engine, Classes: make(map[string]Enforcement, len(obs.Enforcement)+1)}
	for class, v := range obs.Enforcement {
		e.Classes[class] = v
	}
	if obs.Has(CapNoNewPrivileges) {
		e.Classes["process"] = Enforcement{Enforced: true}
	}
	if created != nil {
		for _, class := range unshown(spec, *created) {
			e.Classes[class] = Enforcement{Reason: ReasonUnsupported}
		}
	}
	return e, nil
}

// unshown returns the classes whose settings the created container does not show.
func unshown(spec ContainerSpec, c Container) []string {
	var out []string
	r, a := spec.Resources, c.Resources
	if r.MemoryBytes > 0 && a.MemoryBytes != r.MemoryBytes {
		out = append(out, "resources.memoryBytes")
	}
	if r.MilliCPU > 0 && a.MilliCPU != r.MilliCPU {
		out = append(out, "resources.milliCpu")
	}
	if r.PIDs > 0 && a.PIDs != r.PIDs {
		out = append(out, "resources.pids")
	}
	if spec.Network == "none" && c.Network != "none" {
		out = append(out, "network.none")
	}
	for _, d := range c.Devices {
		if !slices.ContainsFunc(spec.Devices, func(s Device) bool { return s.Source == d.Source }) {
			out = append(out, "devices")
			break
		}
	}
	for _, m := range c.Mounts {
		if m.Type != MountBind {
			continue
		}
		declared := slices.ContainsFunc(spec.Mounts, func(s Mount) bool {
			return s.Type == MountBind && s.Source == m.Source && s.Target == m.Target && (m.ReadOnly || !s.ReadOnly)
		})
		if !declared {
			out = append(out, "filesystem")
			break
		}
	}
	return out
}
