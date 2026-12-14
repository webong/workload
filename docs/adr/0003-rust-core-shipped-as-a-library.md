# Build workload's core in Rust on Ext's libraries and ship it as a library

Status: proposed on 2026-12-14. Revised the same day: container drivers are adapters, not part of the release.

## Context

Workload is a Go module that uses only the standard library (v0.5.0). It applies
complete assignment snapshots, holds each instance to its lease, adopts instances
that are still running after the host restarts, replaces changed ones, lets the host
decide restarts, and never replaces an instance whose termination is uncertain
([the assignment and lease contract](../assignment-lease-contract.md)). Its drivers
run local processes under `workload-supervisor`, containers on Docker, Podman and
Apple Container through the `oci` library, and pods on Kubernetes. ADR 0002 added
interpreter profiles, the `Runner` Definition and one-time runs, and the
`ledgerfinder` module finds interpreters through Ext's ledger.

Consumers are not all written in Go. A PHP, Swift, Python or C++ application needs
to embed workload in its own process, or run it beside itself. A Go shared library
is a poor fit for that: it brings the Go runtime into the host, with its own threads
and signal handlers, it cannot be unloaded, and a process can hold only one.

Ext's C libraries already provide much of the machinery, behind stable C interfaces
and in releases with static and shared libraries, headers and an `interface.json`:

- `lib/ledger` stores graph state in memory, in a file or in SQLite. Its
  `program_scan` operation finds programs without running them. Its supervisor
  (`ext_ledger_supervisor_*`) runs local processes, each leading its own process
  group or inside a Windows job object. It stops them with TERM, then KILL. It keeps
  leases and finds orphans by PID and start time, and it leaves readiness and health
  checks to its caller. It never calls back into the caller.
- `lib/plugin` hosts guests over `ext.io.pc/v1`, with deadlines, cancellation and
  streams. Its subprocess backend runs on Linux and macOS.

Other options were considered:

- **Keep the core in Go.** Embedding stays limited by the Go runtime.
- **Write a C core in this repository.** We do not want C written here.
- **Move workload's rules into Ext's ledger.** Ledger would then hold one product's
  rules, while Ext's libraries are meant to stay generic.

## Decision

### 1. The core is Rust, in this repository

Workload's core is written in Rust in this repository. It owns the rules:

- complete snapshots;
- lease deadlines;
- adoption by identity and launch fingerprint;
- replacement when a revision or setting changes;
- restart decisions and held assignments;
- confirmed stop, and refusing a replacement while termination is uncertain;
- readiness of endpoints;
- choosing an interpreter, and one-time runs (ADR 0002).

It also owns the loop that applies these rules. No C is written in this repository.
Ext's libraries stay generic: they never learn about assignments, leases or restart
decisions.

### 2. Workload ships as a library or as a program

A release contains:

- `libworkload` as a shared library (`.so`, `.dylib`, `.dll`) and a static library;
- `workload.h`, `interface.json` and the licenses;
- a standalone `workload` executable, built from the same core, for running beside
  an application.

Container drivers are not part of the release; they are adapters installed
separately (section 5).

Workload is not published as a Rust crate. Consumers need no Rust toolchain and no
runtime dependency. Ext's libraries are linked in statically, with hidden symbols,
so only `workload_*` is exported and a host that loads its own copy of Ext does not
clash with workload's. Ledger and Agenda cannot be linked that way yet
([webong/ext#321](https://github.com/webong/ext/issues/321)).

### 3. The C interface follows Ext's

The interface mirrors Ext's libraries:

- `workload_open` takes a JSON configuration and returns a handle;
- `workload_call` takes a handle, an operation and a JSON request;
- `workload_close` ends a handle;
- `workload_abi_version` reports the interface version.

`interface.json` describes the operations. They include applying a snapshot,
reading status, waiting for events, answering a decision, starting a run and
shutting down.

Workload never calls back into the host. What it needs from the host arrives as an
event that the host answers with a call: a restart decision (today's
`Options.Restart`), a readiness check, or a report to deliver. So every language
drives it the same way, including one that cannot take a call from a foreign
thread. Each exported function catches Rust panics and returns an error. Workload
installs no signal handlers, and `workload_close` joins every thread it started.

### 4. The core builds on Ext's libraries

- **State**: a ledger store, in memory unless the host configures a file.
- **Local processes**: ledger's supervisor is the local driver.
- **Interpreters**: ledger's `program_scan`.
- **Drivers**: plugin's host loads driver guests.

The core reaches them through a Rust binding to Ext's C headers. `pkg/ext-rust`
today provides the plugin SDK and an engine crate; a ledger binding is to be added
there ([webong/ext#320](https://github.com/webong/ext/issues/320)).

### 5. Drivers are adapters behind `workload.driver/v1`

A driver carries out actions and reports what it observes; it never decides
restarts or leases. The contract `workload.driver/v1`, over `ext.io.pc/v1`, has
these operations:

- capabilities, including which limits the driver enforces;
- start, inspect, wait, stop and remove;
- list the instances the driver owns, for adoption;
- a stream of events.

**Workload owns the contract and a conformance kit. Adapters own the engines.**
Docker, Podman, Apple Container, and Kubernetes if it fits the contract, are
implemented by Ext adapters: guests that speak `ext.io.pc/v1`. One adapter can
implement several host contracts, for example ctx's manager contract and
`workload.driver/v1`, so what an engine needs is known in one place and every host
that talks to that engine shares it. The adapters in xallet/vat for Docker, Podman
and Apple Container are one provider of such drivers; workload names none as
required and does not depend on any consumer.

**Conformance kit.** Today's `oci/ocitest`, the `EngineDriver` tests that restart
without duplicates, and the gVisor boundary checks (#19) become a kit that runs any
driver through Ext's plugin host. Workload refuses a driver that has not passed it,
or reports it as unverified.

**Installing and trusting drivers.** Workload loads the driver adapters that are
installed and trusts them through Ext's package trust. It ships none.

**Versions.** An adapter declares the version of `workload.driver/v1` it
implements, and workload checks it, as `oci` checks `workload.oci/v1` today.

**Out of the box** the local driver is built into the core. A container or
Kubernetes placement is unsupported until a driver adapter for it is installed.
Documentation can name a recommended set of adapters.

**The Go reference.** The Go `oci` packages, `engine_driver.go` and
`kubernetes_driver.go` stay in this repository as the reference that adapters start
from, until adapters pass the kit.

Drivers are the only guests. The programs workload runs stay ordinary programs
chosen by language and interpreter (ADR 0002); they are not written against
`ext.io.pc/v1`.

### 6. Go uses a binding

Go applications use a thin binding that loads `libworkload`, the way `ledgerfinder`
binds ledger through Ext's `cengine` module. The current Go implementation remains
the reference until the Rust core passes the same fixtures (section 7). Then the Go
reconciler, manager, local driver and `workload-supervisor` are retired.

### 7. The contract is fixtures

The core's behaviour is written as fixtures in `testdata/v1`: snapshots,
observations, events and the time go in, and the expected actions and reports come
out. They are derived from the assignment and lease contract and from today's
reconciler, restart and recovery tests. `workload.driver/v1` has fixtures as well.
During the migration the Go implementation and the Rust core must both pass them.

The first set is `testdata/v1/core.json` (`workload.core/v1`). Each scenario is a
list of reconciliation passes. A pass sets the time, the snapshot, events on
instances (exit, unhealthy), resumes and scripted driver and policy answers, and
compares the actions taken (start, stop, decide) in order within each assignment,
the last reported state of each assignment, the published endpoints and the
handles still held. It covers snapshots, leases, replacement, restart decisions and
holds, confirmed and uncertain stops, partial starts and shutdown. The Go test
`TestCoreFixtures` replays it against the reconciler with a controlled clock.
Adoption fixtures wait for the adoption question below; driver fixtures come with
`workload.driver/v1`.

### 8. Restarts are not retries

Workload keeps assigned instances running and asks the host about restarts. It
does not retry operations. Retries of workflow steps belong to the workflow engine
(Ext's Agenda, or the host). A workflow step can produce assignments; workload runs
them.

## Consequences

- ADR 0001 still holds: consumers own the control plane. Snapshots and reports
  cross the C interface as JSON, and a polling `ControlPlane` becomes events the
  host answers.
- ADR 0002's design carries over to the core. The Go `Runner`, `PathFinder` and
  `ledgerfinder` remain the reference until then.
- The README's "uses only the standard library" stops being true of the Go module
  once it becomes a binding. That is a breaking change, made in a new major version.
- Ext needs work, tracked in its repository:
  - a Rust binding for ledger and Agenda ([webong/ext#320](https://github.com/webong/ext/issues/320));
  - static ledger and Agenda libraries that link into another shared library without
    exporting their symbols ([webong/ext#321](https://github.com/webong/ext/issues/321));
  - adopting orphans in ledger's supervisor, below
    ([webong/ext#322](https://github.com/webong/ext/issues/322));
  - Windows support in plugin's subprocess backend, before driver adapters run on
    Windows ([webong/ext#323](https://github.com/webong/ext/issues/323)). The local
    driver runs on Windows through ledger's job objects;
  - amending Ext's sandboxing ADR for workload's runs and this core
    ([webong/ext#324](https://github.com/webong/ext/issues/324));
  - whether plugin and ledger share one process lifecycle, since workload uses both
    ([webong/ext#325](https://github.com/webong/ext/issues/325)).
- Building needs Cargo and Ext's CMake builds or released libraries. CI builds the
  shared library and the program for each platform, and runs the conformance kit
  against the Go reference driver.
- Container support depends on driver adapters being installed. Workload itself
  keeps working without them, with the local driver.

## Migration

1. Define `workload.driver/v1` and its conformance kit, and run the Go `oci` code
   as a driver guest through Ext's plugin host against the kit, beside the current
   Go manager.
2. Write the fixtures and make the Go implementation pass them. Started with
   `testdata/v1/core.json`; adoption and driver fixtures remain.
3. In Ext: add the Rust bindings, make the static libraries embeddable and settle
   orphan adoption (webong/ext#320, #321 and #322).
4. Build the Rust core and its C interface against the fixtures, with the built-in
   local driver and a driver adapter that passes the kit.
5. Prove start, ready, lease renewal, host interruption, adoption and stop,
   including an uncertain stop that blocks a replacement, from the `workload`
   program and from two language hosts.
6. Release the library and the program; make the Go module a binding. Driver
   adapters are released by their own repositories once they pass the kit.

## Open questions

- **Depending on Ext.** Workload earlier had no dependency on Ext, and its Go
  module used only the standard library. This ADR reverses that: the core links
  Ext's libraries, and drivers are Ext adapters. That reversal is still to be
  decided, not settled by this ADR.
- **Adoption after the host restarts.** Ledger's supervisor either blocks on
  orphans (`mark`) or ends them (`terminate`); workload adopts them. Either ledger
  gains an `adopt` policy and a way for processes to outlive their host, or workload
  keeps its own small supervisor program, rebuilt in Rust
  ([webong/ext#322](https://github.com/webong/ext/issues/322)).
- **The standalone program's interface**: commands and JSON on standard input and
  output, a local socket, or HTTP.
- **Versions**: how the C interface version, `workload.driver/v1` and release
  versions relate.
- **The ledger store**: whether a host may share its own Ext store with workload,
  or workload keeps a private one.
