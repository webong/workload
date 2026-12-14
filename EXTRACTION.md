# Extraction provenance

Prepared from Gateway commit `9db868b86a5a67817cfd52f6365a666cea035b86`.
Original sources: `pkg/spinner/provision` and
`mod/arranger/integration/provision.go`. The original MIT attribution is retained.
No Gateway files or integration points have been changed.

This is an independent module. Its contracts intentionally differ from Gateway’s
original provisioning interfaces; it is not a drop-in replacement.

## Completed interface work

- Explicit `Manager.Apply`, `Run`, `Status` and `Shutdown` interface, independent
  of a control-plane transport. Snapshots and observations are copied.
- Per-assignment lease deadlines with validation, explicit renewal, expiry wakeup
  and no implicit renewal of stored snapshots.
- Context-aware definition validation/preparation with recoverable named-port
  placement; drivers derive assignment identity directly from the specification.
- Multiple named TCP endpoints and foreground workers without listeners.
- Explicit memory/CPU/PID limit requests, enforcement where supported and errors
  for unsupported ceilings. One assignment means one instance; no ignored replica
  multiplier or product hostname/path fields.
- Starting, ready, stopping and failure observations; recovery errors propagate
  to callers rather than disappearing into an optional logger.

## Completed recovery work

- Collision-resistant names scoped to node, target and assignment; hashed label
  identities support arbitrary caller strings within Kubernetes label limits.
- Fingerprints cover revision, configuration, launch and driver settings.
  Adoption checks observed execution fields, including requested limits.
- Stale owned resources are replaced; foreign resources remain untouched.
  Known managed handles retain their normal graceful stop path during cleanup.
- Pod deletion carries an atomic UID precondition and confirms disappearance.
  Transport/API failures never stand in for confirmed process termination.
- Ambiguous creation and readiness failures retain a cleanup handle.
- Local processes run under a separate, locked companion supervisor so worker
  exit permits adoption through a private socket. Durable journals and terminal
  receipts preserve ownership and shutdown confirmation without trusting PID files.

## Completed shutdown work

- Run returns shutdown/recovery errors. Shutdown has a total deadline and bounded
  concurrency, is terminal and supports retries of unresolved resources.
- Failed stops withdraw endpoints, retain handles and block duplicate replacement.
- Local process groups receive TERM then KILL, with child reaping. Successful local
  shutdown can be confirmed from a durable receipt after a lost RPC reply.
- Cleanup also discovers resources that were left behind by interrupted creation.

## Run safety from Gateway's shell engine

Two checks on one-shot runs come from Gateway's shell engine,
`pkg/shell/runtime/runtime.go` at Gateway commit
`2305522ca7c4fc5ec9d2a68d33d4069a5f311387`. They were rewritten, not copied:

- **Minimal environment** (from `hookEnvironment`). `Runner.Run` gives a program
  `PATH=/usr/bin:/bin` and its own `Environment` entries, not the host
  environment; `RunSpec.InheritEnvironment` opts in to the host environment.
  Unlike Gateway, the chosen interpreter's directory is put first on `PATH`, so
  interpreters installed by nvm, Homebrew and similar tools find their own
  helpers (`npm`, `#!/usr/bin/env node`). That directory is the one the caller
  already accepted the interpreter from. Gateway's Windows/PowerShell variables
  are not carried over, because runs need Linux or macOS. The `Manager` and the
  local driver still add `Environment` to the host environment.
- **Entry inside the working directory** (from `hookPath`). On the host, and for
  `Runner` launches on the local driver, `Program.Entry` must be a relative path
  that `fs.ValidPath` accepts, with no hidden segments or backslashes. Both the
  working directory and the entry are resolved with `filepath.EvalSymlinks`; an
  entry that resolves outside the working directory, or that is not a regular
  file, is refused, and the launch names the resolved path. Gateway's executable
  bit check is not carried over, because the entry is passed to an interpreter.
  Container launches keep `Entry` as a path inside the image.

## Integration contract and validation limits

Durable placement, exclusive worker ownership and cross-node fencing remain host
responsibilities. Live-manager leases are not a distributed crash watchdog.
An orphaned local supervisor journal requires verified termination before manual
removal; guessing from a PID is intentionally unsupported. Long-running processes
are supported; durable one-shot job acceptance/replay is outside this module.
Local supervision requires Linux/macOS and the companion executable. Unsupported
resource ceilings return errors. Existing Gateway labels are never auto-migrated.

The regression suite uses actual local worker/supervisor subprocesses and private
sockets, plus stateful Docker/Kubernetes command fakes. Opt-in integration suites
also run against a real Docker daemon and a disposable Kind Kubernetes cluster.
They adapt Gateway’s Docker recovery tests and isolated Kind provisioning smoke
without importing Gateway code or requiring Planner/PHP. Hosted CI runs these
real-runtime suites separately from the Linux/macOS unit matrix. These cover the
library lifecycle; product-specific Gateway deployment validation remains separate.
The module is published independently at `github.com/webong/workload`; it has
not been wired into Gateway.
