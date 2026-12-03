// Package sandboxreport states what an oci launch actually enforces, as a report of the
// sandbox contract github.com/webong/ext/src/cto/sandbox.
//
// The boundary and every enforced class come from the engine's Observation and, when
// given, from the created container as the engine reports it. A request contributes only
// what is asked for: it never makes a class enforced. Where the launch asks for more than
// the consumer's policy grants, the engine would run the launch as asked, so the classes
// with refusals are reported unenforced and the report fails closed unless the caller
// accepted them.
package sandboxreport

import (
	"errors"
	"slices"
	"sort"

	"github.com/webong/ext/src/cto/sandbox"
	"github.com/webong/workload/oci"
)

// ErrUnavailable is returned for an observation of an engine that is not available.
var ErrUnavailable = errors.New("sandboxreport: engine is unavailable")

// Input is everything one report is built from.
type Input struct {
	// Observation is the engine's own description. Its boundary and enforcement are the
	// only source of what is enforced.
	Observation oci.Observation
	// Spec is the launch as it is sent to the engine.
	Spec oci.ContainerSpec
	// Container, when set, is the created container as the engine reports it. A class whose
	// setting the container does not show is reported unenforced.
	Container *oci.Container
	// Policy is what the consumer allows. Accepted is the set of boundaries it accepts
	// (empty accepts all), and AcceptUnenforced the classes it agrees to run without.
	Policy           sandbox.Policy
	Accepted         []sandbox.Boundary
	AcceptUnenforced []string
}

// Request is what a launch asks for, in the sandbox vocabulary: its bind mounts as host
// paths, its network, child processes (a container can always create them), its devices,
// its resource bounds, its environment names and secret references, and a workspace
// lifecycle when it mounts a named volume.
func Request(spec oci.ContainerSpec) sandbox.Policy {
	var p sandbox.Policy
	for _, m := range spec.Mounts {
		if m.Type != oci.MountBind {
			continue
		}
		access := []sandbox.Access{sandbox.Read}
		if !m.ReadOnly {
			access = append(access, sandbox.Write)
		}
		p.Filesystem = append(p.Filesystem, sandbox.Path{Path: m.Source, Access: access})
	}
	if spec.Network == "none" {
		p.Network.Mode = sandbox.NetworkNone
	} else {
		p.Network.Mode = sandbox.NetworkOpen // a container network reaches anything routable
	}
	p.Process.Children = true
	for _, d := range spec.Devices {
		p.Devices = append(p.Devices, d.Source)
	}
	if v := spec.Resources.MemoryBytes; v > 0 {
		p.Resources.MemoryBytes = &v
	}
	if v := spec.Resources.MilliCPU; v > 0 {
		p.Resources.MilliCPU = &v
	}
	if v := spec.Resources.PIDs; v > 0 {
		p.Resources.Pids = &v
	}
	for _, e := range spec.Environment {
		p.Environment.Names = append(p.Environment.Names, e.Name)
	}
	for _, s := range spec.Secrets {
		p.Environment.Secrets = append(p.Environment.Secrets, sandbox.Secret{Name: s.Name, Ref: s.Ref})
	}
	var volumes []string
	for _, m := range spec.Mounts {
		if m.Type == oci.MountVolume {
			volumes = append(volumes, m.Source)
		}
	}
	if len(volumes) > 0 {
		sort.Strings(volumes)
		p.Lifecycle = sandbox.Lifecycle{Mode: sandbox.LifecycleWorkspace, Name: volumes[0]}
	}
	return p
}

// Capabilities is what the engine enforces, from its observation alone. It returns
// ErrUnavailable for an unavailable engine and sandbox.ErrInvalid when the observation
// names no engine boundary.
func Capabilities(obs oci.Observation) (sandbox.Capabilities, error) {
	if !obs.Available {
		return sandbox.Capabilities{}, ErrUnavailable
	}
	b := sandbox.Boundary(obs.Boundary)
	if b != sandbox.Container && b != sandbox.Kernel {
		return sandbox.Capabilities{}, sandbox.ErrInvalid
	}
	caps := sandbox.Capabilities{Boundary: b, Driver: obs.Engine, Classes: map[string]sandbox.Support{}}
	for class, e := range obs.Enforcement {
		if slices.Contains(sandbox.Classes, class) {
			caps.Classes[class] = sandbox.Support{Enforced: e.Enforced, Reason: e.Reason}
		}
	}
	if err := caps.Validate(); err != nil {
		return sandbox.Capabilities{}, err
	}
	return caps, nil
}

// Report builds the report for one launch. Like sandbox.Plan it returns the report with
// sandbox.ErrUnsupported when a class the grant needs is not enforced and was not accepted,
// sandbox.ErrDenied for a boundary the consumer does not accept, and sandbox.ErrInvalid
// for malformed input.
func Report(in Input) (sandbox.Report, error) {
	caps, err := Capabilities(in.Observation)
	if err != nil {
		return sandbox.Report{}, err
	}
	if err := sandbox.Accept(in.Accepted, caps.Boundary); err != nil {
		return sandbox.Report{}, err
	}
	grant, refused, err := sandbox.Grant(Request(in.Spec), in.Policy)
	if err != nil {
		return sandbox.Report{}, err
	}
	unsupported := sandbox.Support{Reason: sandbox.ReasonUnsupported}
	// A grant that allows child processes needs only no-new-privileges, which an engine
	// declares as a capability; denying children is what a container cannot do.
	if grant.Process.Children && in.Observation.Has(oci.CapNoNewPrivileges) {
		caps.Classes["process"] = sandbox.Support{Enforced: true}
	}
	// The engine runs the launch, not the grant: every refused class runs beyond the grant.
	for _, r := range refused {
		for _, class := range refusedClasses(r.Class, grant) {
			caps.Classes[class] = unsupported
		}
	}
	if in.Container != nil {
		for _, class := range unverified(in.Spec, *in.Container) {
			caps.Classes[class] = unsupported
		}
	}
	report := sandbox.Report{Boundary: caps.Boundary, Driver: caps.Driver, Grant: grant, Refused: refused}
	outcome, err := sandbox.Enforce(grant, caps, in.AcceptUnenforced)
	report.Enforced = outcome.Enforced
	report.Unenforced = outcome.Unenforced
	return report, err
}

// refusedClasses maps a refusal to the enforcement classes the grant needs for it.
func refusedClasses(refusal string, grant sandbox.Policy) []string {
	switch refusal {
	case "network":
		mode := grant.Network.Mode
		if mode == "" {
			mode = sandbox.NetworkNone
		}
		return []string{"network." + mode}
	case "lifecycle":
		switch grant.Lifecycle.Mode {
		case sandbox.LifecycleSnapshot:
			return []string{"lifecycle.snapshot." + grant.Lifecycle.Restore}
		case "", sandbox.LifecycleFresh:
			return []string{"lifecycle.fresh"}
		}
		return []string{"lifecycle." + grant.Lifecycle.Mode}
	}
	return []string{refusal} // filesystem, process, devices, environment, resources.*
}

// unverified returns the classes whose settings the created container does not show.
func unverified(spec oci.ContainerSpec, c oci.Container) []string {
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
		if !slices.ContainsFunc(spec.Devices, func(s oci.Device) bool { return s.Source == d.Source }) {
			out = append(out, "devices")
			break
		}
	}
	for _, m := range c.Mounts {
		if m.Type != oci.MountBind {
			continue
		}
		declared := slices.ContainsFunc(spec.Mounts, func(s oci.Mount) bool {
			return s.Type == oci.MountBind && s.Source == m.Source && s.Target == m.Target && (m.ReadOnly || !s.ReadOnly)
		})
		if !declared {
			out = append(out, "filesystem")
			break
		}
	}
	return out
}
