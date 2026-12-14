# workload

[![CI](https://github.com/webong/workload/actions/workflows/ci.yml/badge.svg)](https://github.com/webong/workload/actions/workflows/ci.yml)

Run and manage long-running processes from your Go application, locally, in Docker,
or on Kubernetes. Workload starts them, waits for them to be ready, restarts them
if they exit, and stops them when your app no longer needs them.

Your app decides what should run and where. Workload handles running it.

Requires Go 1.25 or newer. The Go module uses only the standard library.

```sh
go get github.com/webong/workload@v0.5.0
```

## Try a complete app

The [Go example](examples/control-plane/) runs real HTTP worker processes and gives
you an API to create, update, scale, and stop them. It runs on Linux and macOS
without Docker or Kubernetes.

From a checkout of this repository:

```sh
mkdir -p bin
go build -o bin/workload-supervisor ./cmd/workload-supervisor
go build -o bin/control-plane ./examples/control-plane
./bin/control-plane -supervisor ./bin/workload-supervisor
```

In another terminal, start two workers:

```sh
curl -fsS -X PUT http://127.0.0.1:8080/workloads/hello \
  -H 'Content-Type: application/json' \
  -d '{"message":"Hello from workload","replicas":2}'

curl -fsS http://127.0.0.1:8080/instances
```

Creation happens in the background. Check `/instances` until both workers have
`ready: true`, then open one of their endpoint URLs. Press Ctrl-C in the app's
terminal to stop the app and its workers.

The example keeps its settings in memory and listens only on your computer. Its
[walkthrough](examples/control-plane/README.md) also covers changing messages,
scaling, expired permissions, and shutdown.

## Use workload in your app

You provide three things:

- A **definition** that turns your app's settings into a command or container to run.
- A **driver** that runs it locally, in Docker, or on Kubernetes.
- **Assignments** describing each instance you want to run, with its ID, settings,
  version, and permission deadline.

A `Manager` connects these pieces. After configuring it, the main calls are:

```go
// Supply the complete list of instances you want to run.
err = manager.Apply(ctx, workload.Snapshot{Assignments: assignments})

// Run the manager until its context is cancelled. Check the returned error.
err = manager.Run(ctx)

// From another goroutine, check each instance's state and ready endpoints.
observations := manager.Status()
```

These calls show the flow; [example_test.go](example_test.go) shows how to configure
and connect the pieces. You can call `Apply` and `Status` while `Run` is active.

Each assignment describes one running instance. To request three copies, provide
three assignments with different IDs. Keep an instance's ID stable across updates.
Change its revision or settings when you want workload to replace it.

`Apply` accepts the full list, rather than a set of changes. Leaving an instance
out requests that it stop; an empty list requests that everything stop. If your
app fails to fetch its settings, keep the previous list and its existing deadlines
instead of sending an empty list.

A `Manager` runs long-running servers and workers. By default it restarts an assigned
process even if that process exits successfully. To run a program once and get its
result, use a `Runner` (see [Run programs](#run-programs)). Workload is not a job
queue: it does not record, retry or replay runs.

### Decide restarts in your app

If your app has its own restart policy, such as a retry budget, backoff or
quarantine, set `Options.Restart`. Workload calls it whenever an instance exits,
reports itself unhealthy or fails to start, and the answer decides what happens next:

```go
m, err := workload.NewManager(workload.Options{
	// ...
	Restart: func(ctx context.Context, f workload.Failure) workload.RestartDecision {
		switch {
		case f.Failures > 5:
			return workload.RestartDecision{Action: workload.RestartDeny}
		case f.Failures > 1:
			return workload.RestartDecision{Action: workload.RestartDefer, RetryAfter: 30 * time.Second}
		}
		return workload.RestartDecision{Action: workload.RestartPermit}
	},
})
```

- `RestartPermit` relaunches now.
- `RestartDefer` waits `RetryAfter`, then asks again.
- `RestartDeny` holds the assignment until you call `manager.Resume(id)`, change its
  revision or settings, or remove it.

A held assignment reports the state `held`, with no endpoints. Workload asks only
after the failed instance is withdrawn and its cleanup is confirmed, so no decision
can start a second instance while the first one's termination is uncertain. Renewing
the lease does not release a hold. Without `Restart`, workload relaunches at once.

## Choose how to run processes

| Driver | What you need |
| --- | --- |
| Local | Linux or macOS, the companion supervisor binary, and a private state directory |
| Docker | Access to a Docker daemon |
| Kubernetes | Access to a Kubernetes cluster |

For local execution, build the supervisor as shown above. Set
`LocalDriverConfig.SupervisorBinary` to its absolute path and `StateDirectory` to
an absolute directory owned by the app's user, with permissions `0700`. Keep this
directory between app restarts: it lets a new app process reconnect to workers
that are already running. Workers must run in the foreground and keep their child
processes in the same process group.

Definitions can describe multiple named TCP endpoints. Workload waits for all of
them to accept connections before reporting the instance as ready. A worker with
no endpoints is considered ready after it starts. When recovering a local process,
reuse the ports supplied to your definition's `Prepare` method.

You can request memory, CPU, and process-count limits. Docker supports all three;
Kubernetes supports memory and CPU. The local driver does not support these limits.
Unsupported requests return an error rather than being silently ignored.

## Container engines

Package [`oci`](oci/) is workload's container engine library: versioned requests and
results for observing an engine, pulling and building images, creating, starting,
stopping, removing and inspecting containers, and reading bounded logs and exec output.
Network, volume, stats and events are optional capabilities; an engine that does not
declare one returns an `unsupported` error. Validation of image references, launches,
mounts, ports, resources, devices, secret references and ownership labels needs no engine.
An exec that outlives its timeout is terminated inside the container where the engine
declares `container.exec.terminate`; its `canceled` error matches `oci.ErrExecTerminated`
only when the engine confirmed that none of the command's processes remain, and otherwise
says the command may still be running.
Docker and Podman provide bounded, label-filtered container events, normalized to a small
set of actions. Events are observations: a stop is still confirmed only by inspection.

Engines live in their own packages and are chosen by the capabilities they declare
(`oci.Select`), never by name. [`oci/docker`](oci/docker/), [`oci/podman`](oci/podman/)
and [`oci/applecontainer`](oci/applecontainer/) drive the Docker, Podman and Apple
Container CLIs, and [`oci/ocifake`](oci/ocifake/) is an in-memory engine for tests. Each
is held to the conformance suite in [`oci/ocitest`](oci/ocitest/).

`oci.EnforcementFor` states what an engine enforces for one launch: its boundary and, for
each sandbox class, whether it is enforced, checked against the container the engine
created. A request never makes a class enforced. Apps that report against Ext's sandbox
contract apply their policy to it; [the sandbox report guide](docs/sandbox-report.md) shows
how.

The Docker driver runs on this library. Its containers set `no-new-privileges`, and the
values of `DockerDriverConfig.EnvironmentFile` reach the container through the CLI's
environment rather than its arguments.

`EngineDriver` runs assignments on any of these engines, with the same leases, adoption,
readiness, relaunch and confirmed stop:

```go
engine := podman.New(podman.Config{})
driver, err := workload.NewEngineDriver(workload.EngineDriverConfig{
	Engine: engine, Driver: workload.DriverPodman,
	NodeID: "node-a", PublishHost: "127.0.0.1",
	StartTimeout: time.Minute, StopTimeout: 30 * time.Second,
})
// Options{Drivers: map[string]workload.Driver{workload.DriverPodman: driver}, ...}
```

`Driver` is the `Spec.Driver` it serves (`DriverPodman`, `DriverAppleContainer`, or a name
you choose); definitions see it in `Placement.Driver`. A launch option the engine does
not declare, such as a PID limit on Apple Container, fails the start as `unsupported`
before anything is created. Apple Container reports no PID, so `Process.PID` is 0 there.
To use an `EnvironmentFile`, give the engine `workload.EnvironmentFileSecrets(path)` as
its secret resolver.

`DockerDriver` and `DriverDocker` are unchanged, and containers they started are adopted
as before. An `EngineDriver` uses the same container names and ownership labels but its
own fingerprint, so pointing one at a `DockerDriver`'s containers replaces each container
once rather than adopting it; it never runs two for one assignment.

## Run programs

A `Runner` runs a program written in a language with an interpreter you choose:
for example `bun` or `node` for JavaScript, `php`, `python3`, `lua` or `sh`. List
the interpreters you accept, in order. Workload uses the first one installed on the
host that meets its minimum version, and never one you did not list.

```go
interpreters, err := workload.NewInterpreters(workload.InterpretersConfig{})
runner, err := workload.NewRunner("program", interpreters)

result, err := runner.Run(ctx, workload.RunSpec{Program: workload.Program{
	Language:         "javascript",
	Interpreters:     []workload.InterpreterChoice{{Name: "bun"}, {Name: "node", MinVersion: "22"}},
	Entry:            "hook.js", // or Source: inline program text
	Arguments:        []string{"deploy"},
	WorkingDirectory: "/srv/hooks",
}})
// result.ExitCode, result.Stdout, result.Stderr, result.Interpreter
```

`Run` executes the program once on the host and never restarts it. A non-zero exit
code is a result, not an error. Output is bounded (1 MiB per stream by default).
When `ctx` ends, the program gets TERM and then KILL; anything it leaves in its
process group is killed when it exits. Runs need Linux or macOS, and resource
limits are refused, as they are for the local driver. Running a program once in a
container is not supported yet.

Runs are meant for programs your app did not write, so by default they get little
from the host:

- **Environment.** The program sees `PATH` and its own `Program.Environment`, not
  the host's environment. `PATH` is the chosen interpreter's directory followed by
  `/usr/bin:/bin`, so an interpreter installed with nvm or Homebrew still finds its
  own tools. Set `Environment: []string{"PATH=..."}` to replace it, or
  `RunSpec.InheritEnvironment` to pass the host environment through. Program
  entries always win.
- **Entry.** `Entry` must be a relative path inside `WorkingDirectory`: no `..`,
  no absolute paths, no hidden files or directories, no backslashes, and no
  symlinks that lead outside. It must be a regular file. Workload passes the
  resolved absolute path to the interpreter. The same check applies when the local
  driver launches a `Runner`; in a container, `Entry` is a path inside the image.

A `Runner` is also a `Definition`, so a `Manager` can keep a program running. Put
a `Program` in the assignment's configuration. The local driver uses an interpreter
installed on the host; container drivers use the interpreter's image, or
`Program.Image` when the program is built into an image.

`DefaultInterpreterProfiles` describes common interpreters. Profiles are data: add
your own, and pin their images by digest in production. Workload finds interpreters
on `PATH` by default; set `InterpretersConfig.Finder` to search elsewhere.

To find interpreters with Ext's ledger, use the separate
[`ledgerfinder`](ledgerfinder/) module, so the root module keeps using only the
standard library. Ledger is a C library your app loads:

```go
native, err := library.Open(os.Getenv("EXT_LEDGER_LIBRARY")) // cengine/library
lib, err := ledger.Bind(native)                              // cengine/ledger
finder, err := ledgerfinder.New(lib)
interpreters, err := workload.NewInterpreters(workload.InterpretersConfig{Finder: finder})
```

Ledger checks each executable and resolves its links without running it. It runs an
interpreter's version command once per executable to check minimum versions.

## Keep control in your app

You do not need a separate scheduling service. Your app can load settings from a
file, a database, or an API and pass them to `Manager.Apply`.

If you prefer workload to poll your service, implement `ControlPlane` and use
`NewReconciler`. The [Go example](examples/control-plane/) demonstrates this approach.
Your app still owns storage, authentication, choosing machines, and deciding which
app process is allowed to manage each instance.

Every assignment passed to `Manager.Apply` needs a future `LeaseUntil`: the time
until which it has permission to run. Renew that permission by supplying a new
list with later deadlines. Renewal alone does not restart a worker. If permission
expires, the running manager stops the worker and removes its ready endpoints.

On restart, workload reconnects to matching processes or containers instead of
starting duplicates. It checks their identity and launch settings before reusing
them. Change the revision when changing referenced secrets or other external
configuration, and pin container image digests when you need a fixed image version.

Your app must ensure that two controllers cannot manage the same instance at once.
An expired lease or a lost connection does not prove that a remote worker has
stopped. Confirm termination, or prevent the old worker from acting, before moving
its work to another machine. For local execution, a supervisor crash blocks
automatic relaunch until you verify that its old workers have stopped. Do not
delete its state files just to force a restart.

## Shut down cleanly

Cancel the context passed to `Run`, then check its returned error. You can also call
`manager.Shutdown(ctx)` directly. It uses the configured stop timeout and your
context's deadline to limit how long cleanup can take.

If shutdown fails, retain ownership and retry `Shutdown`. Workload keeps track of
instances whose cleanup is incomplete and does not replace them while their
termination is uncertain. A manager cannot be restarted after shutdown; create a
new one for a new run.

For the full API rules, including custom drivers and distributed operation, see
the [assignment and lease contract](docs/assignment-lease-contract.md).

## Run the tests

```sh
go test -race ./...
go vet ./...
```

CI runs builds, formatting checks, vet, and race tests on Linux and macOS with
Go 1.25 and the latest stable Go version. It also tests against real Docker, Podman and
Kubernetes environments, runs the Docker and Podman engines with gVisor as their
runtime, and runs an outside consumer (below) against the latest release.

Tests that need only a Docker daemon (the `oci/docker` tests and the restart tests in
`integration/`) run whenever `docker` reaches a daemon and
can pull `busybox`, and skip otherwise. `WORKLOAD_TEST_DOCKER_BINARY` selects another CLI.
In the same way, the `oci/podman` tests run when `podman info` answers
(`WORKLOAD_TEST_PODMAN_BINARY`, `WORKLOAD_TEST_PODMAN_CONNECTION`; CI runs them on Linux),
and the `oci/applecontainer` tests run when `container system status` reports the
services running (`WORKLOAD_TEST_APPLE_CONTAINER_BINARY`; CI cannot run them).
`WORKLOAD_TEST_REQUIRE_DOCKER` and `WORKLOAD_TEST_REQUIRE_PODMAN` turn those skips into
failures, and `WORKLOAD_TEST_BOUNDARY` (`container` or `kernel`) makes the conformance
suite check the boundary the engine reports.

`scripts/consumer-test.sh docker|podman|apple-container` runs
`integration/testdata/consumer` as an outside application: it copies the program into a
fresh module outside this repository, depends on the latest workload release through the
public module proxy (`WORKLOAD_CONSUMER_VERSION` picks another), and runs one assignment
through `EngineDriver`. The assignment must serve on its endpoint, be relaunched after an
outside kill without ever owning two containers, and leave nothing behind after a
desired stop.

To run the remaining integration tests locally, start Docker, then use:

```sh
scripts/integration-test.sh docker

# Also requires Kind and kubectl:
scripts/integration-test.sh kubernetes

# Run both:
scripts/integration-test.sh all
```

The scripts build their test image and clean up the resources they create.
Kubernetes tests use a separate, temporary Kind cluster rather than your current
Kubernetes context. Docker tests use your current Docker context unless you set
`WORKLOAD_TEST_DOCKER_CONTEXT`.
