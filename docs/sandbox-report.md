# Reporting against Ext's sandbox contract

Workload states what an engine enforces for a launch. It does not apply anyone's policy.
`oci.EnforcementFor` returns the engine's boundary and, for each sandbox class, whether it
is enforced:

- The boundary and every enforced class come from the engine's observation. A launch spec
  never makes a class enforced.
- `process` is enforced when the engine declares no-new-privileges. A container can never
  deny child processes.
- Given the container the engine created, any setting it does not show is unenforced: a
  dropped memory, CPU or PID limit, a network other than `none`, or an unexpected device or
  bind mount.

An app that reports through Ext's sandbox contract (`github.com/webong/ext/src/cto/sandbox`)
applies its policy on top. The adapter below does that. It lives in the app, so workload
itself never depends on Ext:

1. Copy the classes into `sandbox.Capabilities`.
2. Check the boundary against the ones the app accepts.
3. Turn the launch into a `sandbox.Policy` request and grant it against the app's policy.
4. Mark every refused class unenforced. The engine runs the launch as asked, not the grant,
   so anything the policy refused would run beyond it.
5. Enforce the grant, failing closed unless the app accepted a class unenforced.

```go
import (
	"slices"
	"sort"

	"github.com/webong/ext/src/cto/sandbox"
	"github.com/webong/workload/oci"
)

// Report applies a consumer's policy to what the engine enforces for a launch.
func Report(e oci.LaunchEnforcement, spec oci.ContainerSpec, policy sandbox.Policy,
	accepted []sandbox.Boundary, acceptUnenforced []string) (sandbox.Report, error) {
	caps := sandbox.Capabilities{Boundary: sandbox.Boundary(e.Boundary), Driver: e.Engine, Classes: map[string]sandbox.Support{}}
	for class, v := range e.Classes {
		if slices.Contains(sandbox.Classes, class) {
			caps.Classes[class] = sandbox.Support{Enforced: v.Enforced, Reason: v.Reason}
		}
	}
	if err := caps.Validate(); err != nil {
		return sandbox.Report{}, err
	}
	if err := sandbox.Accept(accepted, caps.Boundary); err != nil {
		return sandbox.Report{}, err
	}
	grant, refused, err := sandbox.Grant(Request(spec), policy)
	if err != nil {
		return sandbox.Report{}, err
	}
	// The engine runs the launch, not the grant: a refused class runs beyond the grant.
	for _, r := range refused {
		caps.Classes[refusedClass(r.Class, grant)] = sandbox.Support{Reason: sandbox.ReasonUnsupported}
	}
	report := sandbox.Report{Boundary: caps.Boundary, Driver: caps.Driver, Grant: grant, Refused: refused}
	outcome, err := sandbox.Enforce(grant, caps, acceptUnenforced)
	report.Enforced, report.Unenforced = outcome.Enforced, outcome.Unenforced
	return report, err
}

// Request is what a launch asks for, in the sandbox vocabulary.
func Request(spec oci.ContainerSpec) sandbox.Policy {
	var p sandbox.Policy
	var volumes []string
	for _, m := range spec.Mounts {
		switch m.Type {
		case oci.MountBind:
			access := []sandbox.Access{sandbox.Read}
			if !m.ReadOnly {
				access = append(access, sandbox.Write)
			}
			p.Filesystem = append(p.Filesystem, sandbox.Path{Path: m.Source, Access: access})
		case oci.MountVolume:
			volumes = append(volumes, m.Source)
		}
	}
	p.Network.Mode = sandbox.NetworkOpen // a container network reaches anything routable
	if spec.Network == "none" {
		p.Network.Mode = sandbox.NetworkNone
	}
	p.Process.Children = true // a container can always create child processes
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
	if len(volumes) > 0 {
		sort.Strings(volumes)
		p.Lifecycle = sandbox.Lifecycle{Mode: sandbox.LifecycleWorkspace, Name: volumes[0]}
	}
	return p
}

// refusedClass is the enforcement class the grant needs for a refusal.
func refusedClass(refusal string, grant sandbox.Policy) string {
	switch refusal {
	case "network":
		if grant.Network.Mode == "" {
			return "network." + sandbox.NetworkNone
		}
		return "network." + grant.Network.Mode
	case "lifecycle":
		switch grant.Lifecycle.Mode {
		case sandbox.LifecycleSnapshot:
			return "lifecycle.snapshot." + grant.Lifecycle.Restore
		case "", sandbox.LifecycleFresh:
			return "lifecycle.fresh"
		}
		return "lifecycle." + grant.Lifecycle.Mode
	}
	return refusal // filesystem, process, devices, environment, resources.*
}
```

Use it with the engine's observation and, after create, the inspected container:

```go
obs, err := engine.Observe(ctx, oci.ObserveRequest{})
// ...create the container, then inspect it...
got, err := engine.Inspect(ctx, oci.InspectRequest{ID: created.ID})
e, err := oci.EnforcementFor(obs, spec, &got.Container)
report, err := Report(e, spec, policy, accepted, acceptUnenforced)
```

`oci.EnforcementFor` returns an error with code `unavailable` for an unavailable engine and
`invalid` when the observation names no boundary. `Report` returns Ext's `ErrDenied`,
`ErrUnsupported` and `ErrInvalid`, as `sandbox.Plan` does.
