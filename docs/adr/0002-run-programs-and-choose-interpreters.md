# Run programs once and choose their interpreter

Status: proposed on 2026-12-13. Accepted on 2026-12-14 with a first implementation:
interpreter profiles, the `PathFinder`, the `Runner` Definition and host runs.
The ledger finder followed as the `ledgerfinder` module. Container runs are not
built yet.

## Context

Workload runs long-running instances. By default it restarts an instance that
exits, even successfully, and a host can decide restarts through `Options.Restart`.
The README says it is not a queue for one-time jobs.

Consumers also need to run programs they receive and get a result back: a shell
script, a JavaScript or PHP file, a Lua or Python script, a Go program or a
WebAssembly module. These are ordinary programs, not plugins written against a
host protocol. Each needs an interpreter, and the interpreters installed differ
from one host to the next.

Workload already has the two ways a program starts. A Definition prepares a
`LaunchSpec` that names either an executable, which the local driver starts as a
process, or an image, which a container driver or oci engine runs. What is
missing is choosing an interpreter for a program, and running a program once.

## Decision

### 1. Two kinds of launch; a runner is a Definition

A launch stays either direct (an executable) or container (an image). A runner is
a Definition: it turns a program, its language and the caller's acceptable
interpreters into one of those two launches. It is not a third driver. Runner
launches get leases, restarts, limits and observations from the drivers that
already exist.

### 2. Interpreter profiles

An interpreter is described by a profile, which is data:

- the executable names to look for (`node`; `bun`; `deno`; `qjs`; `php`; `python3`);
- the arguments that run a file (`bun run FILE`, `deno run FILE`);
- the arguments that report its version, if it has any;
- the image that supplies it, if one exists.

Workload ships profiles for common interpreters. Callers can add or replace
profiles. Shared code never branches on an interpreter's name.

### 3. Choosing an interpreter

The caller names the language and lists acceptable interpreters in order. Workload
takes the first one that is found on the host and meets any minimum version, and
prepares a direct launch. If none is found, and the first acceptable interpreter
with an image can be placed on a configured container driver, it prepares a
container launch. Otherwise it returns an unsupported error.

Workload never substitutes an interpreter the caller did not list. A discovered
path is a snapshot, so it is checked again when the launch starts.

A `Manager` assignment names its driver before the runner prepares it, so a runner
Definition cannot move a program from the host to a container on its own. With the
local driver it needs a host interpreter; with a container driver it uses an image.
Falling back from one to the other is the host's choice of driver, and the
`Interpreters` type lets the host check first. A run chooses for itself.

### 4. Discovering interpreters

The root module defines a small finder interface and a default built on
`exec.LookPath`, so it keeps using only the standard library. A separate module
provides a finder backed by Ext's ledger (`cengine/ledger` `ScanPrograms`), which
reports each executable's path, resolved path and source without running it.

Neither finder learns a version without running the executable. When a profile
sets a minimum version, workload runs the profile's version arguments once for
each resolved path and caches the answer. A failed or missing probe means the
version is unknown, and an unknown version does not meet a minimum.

### 5. Runs

A run executes a program once. It is a separate entry point from `Manager` and
the reconciler: it has no lease, no restart decision and no observation loop. It
returns the exit code, stdout and stderr bounded to a caller-set size with a
truncation flag, the interpreter and launch it used, and the launch enforcement.

The context's deadline ends a run. Workload stops it the way it stops instances:
TERM then KILL for a local process group, and a confirmed stop and remove for a
container. A stop that is not confirmed is an error, never a result.

A non-zero exit code is a result, not an error. Workload does not record, queue,
retry or replay runs; the host persists and retries them if it needs to.

### 6. Limits and confinement

Runs and runner launches accept the same `ResourceLimits` as instances, and a
limit the chosen launch cannot enforce is an error. Confining a local process
follows Ext's sandbox contract (CTO) and is added to direct launches later, for
instances and runs alike.

### 7. Out of scope

- Running a program inside the caller's process, such as an embedded JavaScript,
  Lua or Go interpreter. It has no isolation and none of workload's limits apply.
- Ext's plugin guest protocol. Workload runs programs; it does not host plugins.
- Scheduling, queues and durable job acceptance.

## Consequences

- The README's "not a queue for one-time jobs" becomes: workload runs programs once
  and returns their result, but it is still not a queue.
- Ext's sandbox ADR (`docs/adr-sandboxing.md`) says Ext launches its own guests
  because workload does not run one-time jobs. That reasoning no longer holds for
  programs, and the ADR needs a matching amendment in the Ext repository.
- The root module stays on the standard library. The ledger finder and any
  interpreter-specific code live in their own modules.
- Consumers keep their own result formats and map a run's result onto them.

## Open questions

- Resolved: a host run starts as a plain child process group, not under the companion
  supervisor. If the calling process dies first, the run's process group keeps
  going and workload does not find or stop it again; a run has no lease or recovery.
  A host that needs that guarantee should run programs under its own supervisor.
- The `oci` contract has no wait operation. A container run either polls `Inspect`
  until the container exits or adds an optional wait capability to engines.
- Whether a run may use `oci.Engine.Exec` in an existing container, to avoid
  creating a container for each run.
- Whether profiles may turn granted paths and network access into an interpreter's
  own permission flags, such as Deno's `--allow-read` and `--allow-net`, and report
  them as enforced.
