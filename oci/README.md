# oci

Workload's container engine library. `oci` is the contract and its portable validation;
engines implement it in their own packages.

| Package | What it is |
| --- | --- |
| `oci` | `Version` (`workload.oci/v1`), the `Engine` interface and optional `NetworkEngine`, `VolumeEngine`, `StatsEngine`, `EventsEngine`; requests and results; error codes; validation; `Select` by capability |
| `oci/docker` | The Docker engine, driven through the docker CLI |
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

## Fixtures

`testdata/v1/validation.json` fixes validation and `sandboxreport/testdata/v1/reports.json`
fixes reports. A change to an existing case makes a `v2` directory.

## Not yet

Podman and Apple Container engines. The Docker engine does not provide events, and exec
cannot kill a command that outlives its timeout inside the container.

## Releasing `oci/sandboxreport`

Its `go.mod` replaces the parent module with `../..` until a workload release contains the
`oci` packages. Tag the parent first, then require that version, drop the `replace`, and tag
`oci/sandboxreport/vX.Y.Z`.
