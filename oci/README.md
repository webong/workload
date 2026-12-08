# oci

Workload's container engine library. `oci` is the contract and its portable validation;
engines implement it in their own packages.

| Package | What it is |
| --- | --- |
| `oci` | `Version` (`workload.oci/v1`), the `Engine` interface and optional `NetworkEngine`, `VolumeEngine`, `StatsEngine`, `EventsEngine`; requests and results; error codes; validation; `Select` by capability |
| `oci/docker` | The Docker engine, driven through the docker CLI |
| `oci/podman` | The Podman engine, driven through the podman CLI (on macOS, through a Podman machine) |
| `oci/applecontainer` | The Apple Container engine, driven through the `container` CLI on macOS: a virtual machine per container, so a kernel boundary |
| `oci/ocifake` | An in-memory engine with injected faults, for tests |
| `oci/ocitest` | The conformance suite every engine runs |
| `oci/sandboxreport` | Observation + launch + created container + consumer policy → `sandbox.Report` of `github.com/webong/ext/src/cto/sandbox`. A nested module (Go 1.26, requires `src/cto`), so the root module stays on Go 1.25 and the standard library |

## Boundaries

- The contract carries no consumer product types. Ownership is caller-supplied labels;
  secrets are opaque references an engine resolves at create time, and their values never
  appear in a request, a result, an error or an engine's argument list. Inspection returns
  environment digests, not values.
- Shared code never branches on an engine's name. An engine declares capabilities in its
  observation; `CheckSupported` refuses a launch option the engine has not declared, and
  the optional operations return `unsupported` when the engine does not provide them.
- Stop is confirmed only by a later inspection. A transport failure is never evidence that
  a container stopped, and a lost create response is resolved by listing by name and labels.
- A sandbox report's boundary and enforced classes come from the engine. A request never
  makes a class enforced, and a launch that exceeds the consumer's grant reports the refused
  classes unenforced.

## Engine conventions

Each engine keeps its tool's conventions in its own package and declares only what the
tool provides.

- Docker and Podman declare the same options. Podman reads limits from the cgroup
  controllers its host delegates: rootless Podman without a controller does not declare
  that limit, and its enforcement reason is `permission`. A Podman whose OCI runtime is a
  virtual machine (`krun`, `kata`) or gVisor reports a kernel boundary, as does Docker with
  such a runtime.
- Apple Container declares no named networks, `network: none`, volumes, devices, PID
  limits, no-new-privileges, stats or events. It allocates whole CPUs and memory in MiB, so
  other values are `unsupported`. Bind mounts must be directories. A published port without
  a host port gets a free one at create time. Inspection reports no PID or exit status,
  logs cannot be selected by time, and a container's name is its ID.
- Engines that resolve image references report them in full
  (`docker.io/library/busybox:1.36.1`), so `Container.Matches` compares normalized
  references (`oci.NormalizeImage`).

## Fixtures

`testdata/v1/validation.json` fixes validation and `sandboxreport/testdata/v1/reports.json`
fixes reports. A change to an existing case makes a `v2` directory.

## Not yet

Assignment paths on Podman and Apple Container: the Docker driver is the only one on the
library, and the others stay off until they show equivalent behavior. No engine provides
events yet, and exec cannot kill a command that outlives its timeout inside the container.
The Apple Container engine passes the conformance and secret tests against container 1.2.0
on Apple silicon, but CI cannot run it, so those tests run only on a Mac.

## Releasing `oci/sandboxreport`

Its `go.mod` requires a released workload, so CI also tests it against the checkout through a
temporary Go workspace. When it needs `oci` changes that are not released yet, tag workload
first, then require that version and tag `oci/sandboxreport/vX.Y.Z`.
