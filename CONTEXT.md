# Workload

Workload executes host-supplied programs: assignments for long-running instances,
and one-shot runs. Consumers own desired state, placement and any control-plane
implementation.

## Language

**Definition**: A technology-specific description of how to validate and prepare
an executable launch.
_Avoid_: control plane

**Specification**: The requested execution settings and desired state of one
assigned instance.

**Assignment**: The host's request to manage one instance under an identity and
lease deadline.
_Avoid_: replica count

**Instance**: A concrete process, container or Pod executing an assignment.
_Avoid_: assignment identity

**Run**: A one-shot execution of a program that ends with an exit code and bounded
output. Workload never restarts a run.
_Avoid_: instance, job queue

**Revision**: A host-supplied positive version of an execution specification.
_Avoid_: ownership epoch

**Node**: The host-selected identity under which a runtime manages its resources.
_Avoid_: worker session

**Target**: An execution scope configured by the host for a driver.
_Avoid_: tenant

**Lease**: The host-supplied deadline after which the live runtime must stop
managing an assignment as running.
_Avoid_: proof of termination

**Observation**: The runtime's report of an assigned instance's state and named
endpoints.
_Avoid_: durable desired state

**Restart decision**: The host's answer, through `Options.Restart`, to a failed
instance: relaunch now, ask again later, or hold until resumed. Asked only after
cleanup is confirmed.
_Avoid_: workload owning retry budgets or backoff

**Fencing**: A host-provided mechanism that prevents an old controller or workload
from acting after ownership changes.
_Avoid_: lease expiry

**Engine**: A container runtime reached through the `oci` contract, described by its
Observation: availability, boundary, capabilities and per-class enforcement.
_Avoid_: choosing an engine by its name

**Capability**: A feature an engine declares. Shared code selects engines and refuses
launch options by capability.

**Launch enforcement**: What a launch actually enforces (`oci.EnforcementFor`), built from
the engine's observation and the created container, never from what the launch requested.
Applying a policy to it is the consuming app's job.

**Launch**: The `LaunchSpec` a Definition prepares. A direct launch names an
executable that the local driver starts as a process. A container launch names an
image that a container driver or oci engine runs.
_Avoid_: worker (a long-running process), thread (workload never executes in the
caller's process)

**Interpreter**: An executable that runs a program written in a language, such as
node, bun, deno, qjs, php, python3, bash or a WASI runtime. A profile names how to
find it, run a file, check its version, and which image supplies it.
_Avoid_: engine (an oci container runtime)

**Runner**: A Definition that chooses an interpreter for a program from the host's
discovered interpreters, in the caller's order of preference, and prepares a direct
or container launch for it. A runner prepares launches; drivers run them.
_Avoid_: CI runner, job agent, third driver
