package workload

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

// restartDriver starts processes the test can crash, mark unhealthy, or refuse to stop.
type restartDriver struct {
	mu        sync.Mutex
	procs     []*restartProcess
	startErr  error
	stopErr   error
	maxLive   int
	failedAll int
}

func (d *restartDriver) Start(_ context.Context, _ Spec, _ Definition) (Process, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.startErr != nil {
		d.failedAll++
		return nil, d.startErr
	}
	p := &restartProcess{driver: d, done: make(chan struct{})}
	d.procs = append(d.procs, p)
	if live := d.liveLocked(); live > d.maxLive {
		d.maxLive = live
	}
	return p, nil
}

func (d *restartDriver) liveLocked() int {
	n := 0
	for _, p := range d.procs {
		if !p.removed {
			n++
		}
	}
	return n
}

func (d *restartDriver) starts() int { d.mu.Lock(); defer d.mu.Unlock(); return len(d.procs) }
func (d *restartDriver) last() *restartProcess {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.procs[len(d.procs)-1]
}
func (d *restartDriver) set(fn func()) { d.mu.Lock(); defer d.mu.Unlock(); fn() }

type restartProcess struct {
	driver    *restartDriver
	done      chan struct{}
	once      sync.Once
	err       error
	unhealthy error
	removed   bool // its resource is cleaned up
}

// crash makes the process exit on its own; its resource still needs cleanup.
func (p *restartProcess) crash(err error) {
	p.driver.mu.Lock()
	p.err = err
	p.driver.mu.Unlock()
	p.once.Do(func() { close(p.done) })
}
func (p *restartProcess) PID() int { return 7 }
func (p *restartProcess) Endpoints() []Endpoint {
	return []Endpoint{{"http", "127.0.0.1", 9000}}
}
func (p *restartProcess) Done() <-chan struct{} { return p.done }
func (p *restartProcess) Err() error            { p.driver.mu.Lock(); defer p.driver.mu.Unlock(); return p.err }
func (p *restartProcess) Health() error {
	p.driver.mu.Lock()
	defer p.driver.mu.Unlock()
	return p.unhealthy
}
func (p *restartProcess) Stop(context.Context) error {
	p.driver.mu.Lock()
	err := p.driver.stopErr
	if err == nil {
		p.removed = true
	}
	p.driver.mu.Unlock()
	if err != nil {
		return err
	}
	p.once.Do(func() { close(p.done) })
	return nil
}

// decisions records every failure the policy sees and answers from a script.
type decisions struct {
	mu      sync.Mutex
	seen    []Failure
	answers []RestartDecision // the last answer repeats
}

func (d *decisions) policy(_ context.Context, f Failure) RestartDecision {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.seen = append(d.seen, f)
	if len(d.answers) == 0 {
		return RestartDecision{Action: RestartPermit}
	}
	a := d.answers[0]
	if len(d.answers) > 1 {
		d.answers = d.answers[1:]
	}
	return a
}
func (d *decisions) failures() []Failure {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]Failure(nil), d.seen...)
}

func newRestartManager(t *testing.T, d *restartDriver, policy RestartPolicy) *Manager {
	t.Helper()
	m, err := NewManager(Options{NodeID: "node", Definitions: []Definition{&fakeWorkload{"test"}}, Drivers: map[string]Driver{DriverLocal: d},
		PollInterval: 5 * time.Millisecond, StartTimeout: time.Second, StopTimeout: 100 * time.Millisecond, Restart: policy})
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func state(m *Manager) (string, int) {
	s := m.Status()
	if len(s) != 1 {
		return "", 0
	}
	return s[0].State, len(s[0].Endpoints)
}

func startOne(t *testing.T, m *Manager, d *restartDriver) Spec {
	t.Helper()
	a := leased("one", time.Minute)
	if err := m.Apply(t.Context(), Snapshot{[]Spec{a}}); err != nil {
		t.Fatal(err)
	}
	runManager(t, m)
	waitUntil(t, func() bool { s, _ := state(m); return s == "running" && d.starts() == 1 })
	return a
}

// stays fails the test if check stops holding within a few poll intervals.
func stays(t *testing.T, what string, check func() bool) {
	t.Helper()
	for range 20 {
		if !check() {
			t.Fatalf("%s did not hold", what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func TestDefaultRestartRelaunchesAtOnce(t *testing.T) {
	d := &restartDriver{}
	m := newRestartManager(t, d, nil)
	startOne(t, m, d)
	d.last().crash(errors.New("boom"))
	waitUntil(t, func() bool { s, _ := state(m); return d.starts() == 2 && s == "running" })
}

func TestDeniedRestartHoldsUntilResume(t *testing.T) {
	d := &restartDriver{}
	p := &decisions{answers: []RestartDecision{{Action: RestartDeny}, {Action: RestartPermit}}}
	m := newRestartManager(t, d, p.policy)
	startOne(t, m, d)
	crashed := d.last()
	crashed.crash(errors.New("boom"))
	waitUntil(t, func() bool { s, _ := state(m); return s == StateHeld })

	f := p.failures()
	if len(f) != 1 || f[0].Reason != FailureExited || f[0].Err == nil || f[0].Failures != 1 || f[0].Spec.AssignmentID != "one" {
		t.Fatalf("policy saw %+v", f)
	}
	d.set(func() {
		if !crashed.removed {
			t.Error("the crashed instance was not cleaned up before holding")
		}
	})
	stays(t, "a denied assignment without an instance or endpoints", func() bool {
		s, endpoints := state(m)
		return s == StateHeld && endpoints == 0 && d.starts() == 1
	})

	if err := m.Resume("one"); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, func() bool { s, _ := state(m); return s == "running" && d.starts() == 2 })
	stays(t, "one relaunch after resume", func() bool { return d.starts() == 2 })
	d.set(func() {
		if d.maxLive != 1 {
			t.Errorf("%d instances ran at once", d.maxLive)
		}
	})
}

func TestDeferredRestartAsksAgainLater(t *testing.T) {
	d := &restartDriver{}
	p := &decisions{answers: []RestartDecision{{Action: RestartDefer, RetryAfter: 60 * time.Millisecond}, {Action: RestartPermit}}}
	m := newRestartManager(t, d, p.policy)
	startOne(t, m, d)
	crashedAt := time.Now()
	d.last().crash(nil)
	waitUntil(t, func() bool { s, _ := state(m); return s == StateHeld })
	waitUntil(t, func() bool { s, _ := state(m); return s == "running" && d.starts() == 2 })
	if waited := time.Since(crashedAt); waited < 60*time.Millisecond {
		t.Fatalf("relaunched after %s, before the deferral ended", waited)
	}
	f := p.failures()
	if len(f) != 2 || f[0].Failures != 1 || f[1].Failures != 1 || f[1].Reason != FailureExited {
		t.Fatalf("policy saw %+v", f)
	}
}

// The policy is not asked while cleanup is unconfirmed, so no decision can start a
// second instance beside one whose termination is uncertain.
func TestUnconfirmedCleanupIsNeverRestarted(t *testing.T) {
	d := &restartDriver{}
	p := &decisions{}
	m := newRestartManager(t, d, p.policy)
	startOne(t, m, d)
	d.set(func() { d.stopErr = errors.New("daemon unreachable") })
	d.last().crash(errors.New("boom"))
	waitUntil(t, func() bool { s, _ := state(m); return s == "stop-failed" })
	stays(t, "no decision and no relaunch while cleanup fails", func() bool {
		s, endpoints := state(m)
		// Each retry reports stopping, then stop-failed.
		return len(p.failures()) == 0 && d.starts() == 1 && endpoints == 0 && (s == "stopping" || s == "stop-failed")
	})
	d.set(func() { d.stopErr = nil })
	waitUntil(t, func() bool { s, _ := state(m); return s == "running" && d.starts() == 2 })
	if f := p.failures(); len(f) != 1 || f[0].Reason != FailureExited {
		t.Fatalf("policy saw %+v", f)
	}
	d.set(func() {
		if d.maxLive != 1 {
			t.Errorf("%d instances ran at once", d.maxLive)
		}
	})
}

func TestUnhealthyInstanceIsStoppedBeforeTheDecision(t *testing.T) {
	d := &restartDriver{}
	p := &decisions{answers: []RestartDecision{{Action: RestartDeny}}}
	m := newRestartManager(t, d, p.policy)
	startOne(t, m, d)
	sick := d.last()
	d.set(func() { sick.unhealthy = errors.New("readiness probe failed") })
	waitUntil(t, func() bool { s, _ := state(m); return s == StateHeld })
	d.set(func() {
		if !sick.removed {
			t.Error("the unhealthy instance is still running")
		}
	})
	if f := p.failures(); len(f) != 1 || f[0].Reason != FailureUnhealthy || f[0].Err == nil {
		t.Fatalf("policy saw %+v", f)
	}
}

func TestFailedStartIsDecidedToo(t *testing.T) {
	d := &restartDriver{startErr: errors.New("image not found")}
	p := &decisions{answers: []RestartDecision{{Action: RestartDeny}}}
	m := newRestartManager(t, d, p.policy)
	if err := m.Apply(t.Context(), Snapshot{[]Spec{leased("one", time.Minute)}}); err != nil {
		t.Fatal(err)
	}
	runManager(t, m)
	waitUntil(t, func() bool { s, _ := state(m); return s == StateHeld })
	stays(t, "no further start attempts", func() bool {
		var attempts int
		d.set(func() { attempts = d.failedAll })
		return attempts == 1
	})
	if f := p.failures(); len(f) != 1 || f[0].Reason != FailureStart || f[0].Err == nil {
		t.Fatalf("policy saw %+v", f)
	}
}

func TestFailuresCountUntilResume(t *testing.T) {
	d := &restartDriver{}
	p := &decisions{answers: []RestartDecision{{Action: RestartPermit}, {Action: RestartDeny}, {Action: RestartPermit}}}
	m := newRestartManager(t, d, p.policy)
	startOne(t, m, d)
	d.last().crash(nil)
	waitUntil(t, func() bool { s, _ := state(m); return s == "running" && d.starts() == 2 })
	d.last().crash(nil)
	waitUntil(t, func() bool { s, _ := state(m); return s == StateHeld })
	if err := m.Resume("one"); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, func() bool { s, _ := state(m); return s == "running" && d.starts() == 3 })
	d.last().crash(nil)
	waitUntil(t, func() bool { return len(p.failures()) == 3 })
	got := []int{}
	for _, f := range p.failures() {
		got = append(got, f.Failures)
	}
	if got[0] != 1 || got[1] != 2 || got[2] != 1 {
		t.Fatalf("failure counts %v, want [1 2 1]", got)
	}
}

func TestHoldSurvivesLeaseRenewalAndEndsWithANewExecution(t *testing.T) {
	d := &restartDriver{}
	p := &decisions{answers: []RestartDecision{{Action: RestartDeny}}}
	m := newRestartManager(t, d, p.policy)
	a := startOne(t, m, d)
	d.last().crash(nil)
	waitUntil(t, func() bool { s, _ := state(m); return s == StateHeld })

	renewed := a
	renewed.LeaseUntil = time.Now().Add(2 * time.Minute)
	if err := m.Apply(t.Context(), Snapshot{[]Spec{renewed}}); err != nil {
		t.Fatal(err)
	}
	stays(t, "the hold across a lease renewal", func() bool { s, _ := state(m); return s == StateHeld && d.starts() == 1 })

	next := renewed
	next.Revision++
	if err := m.Apply(t.Context(), Snapshot{[]Spec{next}}); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, func() bool { s, _ := state(m); return s == "running" && d.starts() == 2 })
}

func TestRemovingAHeldAssignmentForgetsTheHold(t *testing.T) {
	d := &restartDriver{}
	p := &decisions{answers: []RestartDecision{{Action: RestartDeny}, {Action: RestartPermit}}}
	m := newRestartManager(t, d, p.policy)
	a := startOne(t, m, d)
	d.last().crash(nil)
	waitUntil(t, func() bool { s, _ := state(m); return s == StateHeld })
	stopped := a
	stopped.DesiredState = DesiredStopped
	if err := m.Apply(t.Context(), Snapshot{[]Spec{stopped}}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(20 * time.Millisecond)
	if err := m.Apply(t.Context(), Snapshot{[]Spec{a}}); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, func() bool { s, _ := state(m); return s == "running" && d.starts() == 2 })
}

func TestResumeAfterShutdownIsRefused(t *testing.T) {
	m := newRestartManager(t, &restartDriver{}, nil)
	if err := m.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := m.Resume("one"); !errors.Is(err, ErrClosed) {
		t.Fatalf("resume after shutdown: %v", err)
	}
}
