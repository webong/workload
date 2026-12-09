package workload

import (
	"context"
	"sync"
	"time"
)

// Why an assignment's instance failed.
const (
	FailureExited    = "exited"    // the instance exited on its own
	FailureUnhealthy = "unhealthy" // the instance reported itself unhealthy and was stopped
	FailureStart     = "start"     // starting the instance or waiting for readiness failed
)

// StateHeld is reported for an assignment whose relaunch the RestartPolicy has
// deferred or denied. It has no running instance and no endpoints.
const StateHeld = "held"

// RestartAction is a RestartPolicy's answer.
type RestartAction int

const (
	// RestartPermit relaunches the instance now.
	RestartPermit RestartAction = iota
	// RestartDefer holds the assignment and asks the policy again after RetryAfter.
	RestartDefer
	// RestartDeny holds the assignment until Resume, a new execution (another
	// revision or configuration), or its removal from the snapshot.
	RestartDeny
)

// RestartDecision is what a RestartPolicy decided for one failure.
type RestartDecision struct {
	Action RestartAction
	// RetryAfter is how long RestartDefer waits before asking again. At most one
	// poll interval is waited when it is zero.
	RetryAfter time.Duration
}

// Failure describes one failed instance of an assignment.
type Failure struct {
	// Spec is the assignment as currently desired. It is the same execution that failed.
	Spec   Spec
	Reason string // FailureExited, FailureUnhealthy or FailureStart
	Err    error  // the instance's or driver's error, when there is one
	// Failures counts this execution's failures on this node since it was first
	// started or last resumed, including this one.
	Failures int
}

// RestartPolicy decides whether a failed assignment is relaunched. It is called
// only after the failed instance's cleanup is confirmed or its start failed, so a
// decision can never let a second instance run while termination is uncertain.
// It is called serially from reconciliation and must return promptly; the context
// ends after the manager's stop timeout. Workload always withdraws endpoints and
// removes the failed instance first.
//
// A nil policy relaunches at once, which is the default behavior.
type RestartPolicy func(context.Context, Failure) RestartDecision

// hold is an assignment whose relaunch the policy deferred or denied.
type hold struct {
	failure Failure
	action  RestartAction
	until   time.Time // when a deferral asks again
}

// restarts is the reconciler's restart-decision state. Everything except resumed
// is touched only with the reconciler's state lock held.
type restarts struct {
	policy RestartPolicy
	// undecided holds failures whose instance is gone and that the policy has not
	// yet seen, decided where the current snapshot is known.
	undecided map[string]Failure
	held      map[string]hold
	counts    map[string]Failure // last failure per assignment, for Failures

	resumeMu sync.Mutex
	resumed  map[string]bool
}

func newRestarts(policy RestartPolicy) restarts {
	return restarts{policy: policy, undecided: map[string]Failure{}, held: map[string]hold{}, counts: map[string]Failure{}, resumed: map[string]bool{}}
}

// Resume releases a held assignment on the next reconciliation pass and resets its
// failure count. It does nothing for an assignment that is not held then.
func (r *Reconciler) Resume(assignmentID string) {
	r.restarts.resumeMu.Lock()
	r.restarts.resumed[assignmentID] = true
	r.restarts.resumeMu.Unlock()
}

func (r *Reconciler) takeResumed() map[string]bool {
	r.restarts.resumeMu.Lock()
	defer r.restarts.resumeMu.Unlock()
	taken := r.restarts.resumed
	r.restarts.resumed = map[string]bool{}
	return taken
}

// failed records that a failed instance is gone, so the policy sees it before the
// assignment can start again.
func (r *Reconciler) failed(managed *managedProcess) {
	if managed.failure == "" {
		return
	}
	r.restarts.undecided[managed.instanceID] = Failure{Spec: managed.spec, Reason: managed.failure, Err: managed.failErr}
}

// forgetRestarts drops decisions for assignments that are gone, stopped, or now
// run another execution. A lapsed lease keeps them: the host has not changed its mind.
func (r *Reconciler) forgetRestarts(snapshot []Spec, resumed map[string]bool) {
	current := make(map[string]Spec, len(snapshot))
	for _, s := range snapshot {
		current[s.AssignmentID] = s
	}
	keep := func(id string, failed Spec) bool {
		s, ok := current[id]
		return ok && s.DesiredState == DesiredRunning && sameExecution(s, failed)
	}
	for id, f := range r.restarts.undecided {
		if !keep(id, f.Spec) {
			delete(r.restarts.undecided, id)
		}
	}
	for id, h := range r.restarts.held {
		if !keep(id, h.failure.Spec) || resumed[id] {
			delete(r.restarts.held, id)
		}
	}
	for id, f := range r.restarts.counts {
		if !keep(id, f.Spec) || resumed[id] {
			delete(r.restarts.counts, id)
		}
	}
}

// mayStart applies the restart policy to an assignment without an instance and
// reports whether it may start now.
func (r *Reconciler) mayStart(ctx context.Context, spec Spec) bool {
	id := spec.AssignmentID
	if f, ok := r.restarts.undecided[id]; ok {
		delete(r.restarts.undecided, id)
		f.Spec = spec
		if last, ok := r.restarts.counts[id]; ok && sameExecution(last.Spec, spec) {
			f.Failures = last.Failures
		}
		f.Failures++
		r.restarts.counts[id] = f
		r.decide(ctx, f)
	}
	if h, ok := r.restarts.held[id]; ok && h.action == RestartDefer && !time.Now().Before(h.until) {
		delete(r.restarts.held, id)
		h.failure.Spec = spec
		r.decide(ctx, h.failure)
	}
	h, ok := r.restarts.held[id]
	if !ok {
		return true
	}
	report := InstanceReport{AssignmentID: id, WorkloadID: spec.ID, NodeID: r.config.NodeID, Runtime: spec.Driver,
		State: StateHeld, Revision: spec.Revision, Error: h.failure.Reason}
	if h.failure.Err != nil {
		report.Error += ": " + h.failure.Err.Error()
	}
	reportCtx, cancel := context.WithTimeout(ctx, r.nextDeadline(r.config.StopTimeout))
	defer cancel()
	if err := r.control.Report(reportCtx, spec.ID, id, report); err != nil {
		r.logger.Warn("Failed to report provisioned instance %s: %v", id, err)
	}
	return false
}

func (r *Reconciler) decide(ctx context.Context, f Failure) {
	if r.restarts.policy == nil {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, r.config.StopTimeout)
	d := r.restarts.policy(ctx, f)
	cancel()
	switch d.Action {
	case RestartPermit:
		return
	case RestartDefer:
		wait := d.RetryAfter
		if wait <= 0 {
			wait = r.config.PollInterval
		}
		r.restarts.held[f.Spec.AssignmentID] = hold{failure: f, action: RestartDefer, until: time.Now().Add(wait)}
	default: // RestartDeny, and anything unknown fails closed
		r.restarts.held[f.Spec.AssignmentID] = hold{failure: f, action: RestartDeny}
	}
	r.logger.Info("Holding workload instance %s after %s", f.Spec.AssignmentID, f.Reason)
}

// nextRestart shortens a wait to the earliest deferral.
func (r *Reconciler) nextRestart(wait time.Duration) time.Duration {
	for _, h := range r.restarts.held {
		if h.action == RestartDefer {
			if d := time.Until(h.until); d < wait {
				wait = d
			}
		}
	}
	return wait
}
