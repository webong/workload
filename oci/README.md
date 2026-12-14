# oci

Workload's container engine library. `oci` is the contract and its portable validation;
engines implement it in their own packages.

| Package | What it is |
| --- | --- |
| `oci` | `Version` (`workload.oci/v1`), the `Engine` interface and optional `NetworkEngine`, `VolumeEngine`, `StatsEngine`, `EventsEngine`; requests and results; error codes; validation; `Select` by capability; `EnforcementFor` |
| `oci/docker` | The Docker engine, driven through the docker CLI |
| `oci/podman` | The Podman engine, driven through the podman CLI (on macOS, through a Podman machine) |
| `oci/applecontainer` | The Apple Container engine, driven through the `container` CLI on macOS: a virtual machine per container, so a kernel boundary |
| `oci/ocifake` | An in-memory engine with injected faults, for tests |
| `oci/ocitest` | The conformance suite every engine runs |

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
- `EnforcementFor` takes the boundary and enforced classes from the engine, and marks a
  class unenforced when the created container does not show its setting. A request never
  makes a class enforced. Policy, such as grants, refusals and accepted boundaries, belongs
  to the consuming app; [the sandbox report guide](../docs/sandbox-report.md) shows how to
  apply Ext's.

## Engine conventions

Each engine keeps its tool's conventions in its own package and declares only what the
tool provides.

- Docker and Podman declare the same options. Podman reads limits from the cgroup
  controllers its host delegates: rootless Podman without a controller does not declare
  that limit, and its enforcement reason is `permission`. A Podman whose OCI runtime is a
  virtual machine (`krun`, `kata`) or gVisor reports a kernel boundary, as does Docker with
  such a runtime.
- Under gVisor, the PID limit (`resources.pids`) also counts the sandbox's own host
  threads. The ceiling holds, but the container can start fewer processes than the
  limit: in CI, a limit of 64 left room for 17, and a limit of 16 stops the sandbox from
  starting at all. Allow about 48 more than the processes the program needs.
- Apple Container declares no named networks, `network: none`, volumes, devices, PID
  limits, no-new-privileges, stats or events. It allocates whole CPUs and memory in MiB,
  so other values, and memory below 200 MiB, are `unsupported`. Bind mounts must be
  directories. A published port without a host port gets a free one at create time.
  Inspection reports no PID or exit status, logs cannot be selected by time, and a
  container's name is its ID.
- An exec's timeout bounds the command, not only the wait for it. All three engines mark
  each exec's processes with a `WORKLOAD_OCI_EXEC` environment entry, which children
  inherit, and declare `container.exec.terminate`: when the timeout or the context ends
  while the command runs, the engine stops the CLI and, in a second exec as the same user,
  kills every process carrying the marker. The `canceled` error matches
  `oci.ErrExecTerminated` only when two scans of `/proc`, taken apart, found none left.
  The second exec needs `/bin/sh`, `grep` and `kill` in the image (busybox has them); an
  image without them, or a process that clears its environment, leaves the error saying
  "the command may still be running in the container", with the reason.
- Docker and Podman provide events (`oci.Events`) through `docker events` and
  `podman events`, bounded by the request's window, `Limit` (default 1000) and the output
  read, with `Truncated` set when more matched. A window that ends in the future waits
  for it. Actions are normalized to `create`, `start`, `exit`, `kill`, `oom`, `stop` and
  `destroy` (Docker `die` and Podman `died` are `exit`; Podman `remove` is `destroy`);
  `Event.Raw` keeps the engine's action, and other events (exec, attach, health) are left
  out. Apple Container 1.2 has no events command, so its events are `unsupported`.
  Events are observations: a missing event proves nothing, and an `exit` or `stop` event
  does not confirm that a container stopped. Only an inspection does.
- Engines that resolve image references report them in full
  (`docker.io/library/busybox:1.36.1`), so `Container.Matches` compares normalized
  references (`oci.NormalizeImage`).

## Fixtures

`testdata/v1/validation.json` fixes validation. A change to an existing case makes a `v2`
directory.

## Not yet

The Apple Container engine passes the conformance and secret tests, and
`workload.EngineDriver` passes the restart-without-duplicates tests in `integration/`,
against container 1.2.0 on Apple silicon. CI cannot run it, so those tests run only on a
Mac; CI runs them against Docker and Podman, both with their usual runtime and with gVisor
(`runsc`) as the default runtime, where they must report a kernel boundary.
