package workload

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"sort"
	"sync"
	"testing"
	"time"
)

// The workload.core/v1 fixtures describe the core's behaviour independently of
// Go. Each step sets the time, the snapshot, events and scripted driver and
// policy answers, runs one reconciliation pass (or a shutdown), and compares
// what the core did. Any implementation of the core must pass them.

type coreFixtures struct {
	Contract  string         `json:"contract"`
	About     string         `json:"about"`
	Epoch     time.Time      `json:"epoch"`
	Scenarios []coreScenario `json:"scenarios"`
}

type coreScenario struct {
	Name   string `json:"name"`
	About  string `json:"about"`
	Config struct {
		PollInterval      float64 `json:"poll_interval"`
		StopTimeout       float64 `json:"stop_timeout"`
		CoordinationLease float64 `json:"coordination_lease"`
		RestartPolicy     bool    `json:"restart_policy"`
	} `json:"config"`
	Steps []coreStep `json:"steps"`
}

type fixtureAssignment struct {
	ID       string          `json:"id"`
	Workload string          `json:"workload"`
	Revision int64           `json:"revision"`
	Desired  string          `json:"desired"`
	Lease    *float64        `json:"lease"`
	Config   json.RawMessage `json:"config"`
}

type fixtureDecision struct {
	Action     string  `json:"action"`
	RetryAfter float64 `json:"retry_after"`
}

type coreStep struct {
	About         string                     `json:"about"`
	Time          float64                    `json:"time"`
	Snapshot      *[]fixtureAssignment       `json:"snapshot"`
	SnapshotError bool                       `json:"snapshot_error"`
	Start         map[string]string          `json:"start"`
	Stop          map[string]string          `json:"stop"`
	Decisions     map[string]fixtureDecision `json:"decisions"`
	Exit          []string                   `json:"exit"`
	Unhealthy     []string                   `json:"unhealthy"`
	Resume        []string                   `json:"resume"`
	Shutdown      bool                       `json:"shutdown"`
	Expect        fixtureExpect              `json:"expect"`
}

type fixtureExpect struct {
	Actions       []fixtureAction    `json:"actions"`
	Status        *map[string]string `json:"status"`
	Published     *[]string          `json:"published"`
	Instances     *[]string          `json:"instances"`
	ShutdownError *bool              `json:"shutdown_error"`
}

type fixtureAction struct {
	Op         string `json:"op"`
	Assignment string `json:"assignment"`
	Revision   int64  `json:"revision,omitempty"`
	Reason     string `json:"reason,omitempty"`
	Failures   int    `json:"failures,omitempty"`
}

func (a fixtureAction) String() string {
	switch a.Op {
	case "start":
		return fmt.Sprintf("start %s r%d", a.Assignment, a.Revision)
	case "decide":
		return fmt.Sprintf("decide %s %s %d", a.Assignment, a.Reason, a.Failures)
	}
	return a.Op + " " + a.Assignment
}

func TestCoreFixtures(t *testing.T) {
	raw, err := os.ReadFile("testdata/v1/core.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixtures coreFixtures
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err = decoder.Decode(&fixtures); err != nil {
		t.Fatalf("decode fixtures: %v", err)
	}
	if fixtures.Contract != "workload.core/v1" || fixtures.Epoch.IsZero() {
		t.Fatalf("unexpected fixture header %q %v", fixtures.Contract, fixtures.Epoch)
	}
	names := map[string]bool{}
	for _, scenario := range fixtures.Scenarios {
		if names[scenario.Name] {
			t.Fatalf("duplicate scenario %q", scenario.Name)
		}
		names[scenario.Name] = true
		t.Run(scenario.Name, func(t *testing.T) { runCoreScenario(t, fixtures.Epoch, scenario) })
	}
}

func seconds(s, fallback float64) time.Duration {
	if s <= 0 {
		s = fallback
	}
	return time.Duration(s * float64(time.Second))
}

type coreHarness struct {
	t        *testing.T
	epoch    time.Time
	mu       sync.Mutex
	clock    time.Time
	snapshot []Spec
	fetchErr bool
	start    map[string]string
	stop     map[string]string
	decision map[string]fixtureDecision
	actions  []fixtureAction
	status   map[string]string
	public   map[string]bool
	current  map[string]*fixtureProcess
}

func runCoreScenario(t *testing.T, epoch time.Time, s coreScenario) {
	h := &coreHarness{t: t, epoch: epoch, clock: epoch, start: map[string]string{}, stop: map[string]string{},
		decision: map[string]fixtureDecision{}, status: map[string]string{}, public: map[string]bool{}, current: map[string]*fixtureProcess{}}
	config := ReconcilerConfig{
		NodeID: "node-a", Drivers: []string{"fixture"},
		PollInterval:      seconds(s.Config.PollInterval, 1),
		StopTimeout:       seconds(s.Config.StopTimeout, 1),
		CoordinationLease: seconds(s.Config.CoordinationLease, 3600),
	}
	if s.Config.RestartPolicy {
		config.Restart = h.policy
	}
	r, err := NewReconciler(config, h, h, h, discardLogger{})
	if err != nil {
		t.Fatal(err)
	}
	r.now = func() time.Time {
		h.mu.Lock()
		defer h.mu.Unlock()
		return h.clock
	}
	for i, step := range s.Steps {
		label := fmt.Sprintf("step %d (t=%g)", i+1, step.Time)
		if step.About != "" {
			label += ": " + step.About
		}
		h.apply(step)
		for _, id := range step.Resume {
			r.Resume(id)
		}
		var shutdownErr error
		if step.Shutdown {
			shutdownErr = r.Shutdown(context.Background())
		} else if err = r.reconcile(context.Background()); err != nil {
			t.Fatalf("%s: reconcile: %v", label, err)
		}
		h.check(label, r, step.Expect, shutdownErr)
	}
}

func (h *coreHarness) apply(step coreStep) {
	h.mu.Lock()
	defer h.mu.Unlock()
	at := h.epoch.Add(seconds(step.Time, 0))
	if step.Time > 0 && at.Before(h.clock) {
		h.t.Fatalf("step time %g goes backwards", step.Time)
	}
	if step.Time > 0 {
		h.clock = at
	}
	if step.Snapshot != nil {
		h.snapshot = nil
		for _, a := range *step.Snapshot {
			spec := Spec{AssignmentID: a.ID, ID: a.Workload, Type: "fixture", Driver: "fixture", DesiredState: a.Desired, Revision: a.Revision, Configuration: a.Config}
			if spec.ID == "" {
				spec.ID = "workload-" + a.ID
			}
			if spec.DesiredState == "" {
				spec.DesiredState = DesiredRunning
			}
			if spec.Revision == 0 {
				spec.Revision = 1
			}
			if len(spec.Configuration) == 0 {
				spec.Configuration = json.RawMessage(`{}`)
			}
			if a.Lease != nil {
				spec.LeaseUntil = h.epoch.Add(seconds(*a.Lease, 0))
			}
			h.snapshot = append(h.snapshot, spec)
		}
	}
	h.fetchErr = step.SnapshotError
	for id, mode := range step.Start {
		h.start[id] = mode
	}
	for id, mode := range step.Stop {
		h.stop[id] = mode
	}
	for id, d := range step.Decisions {
		h.decision[id] = d
	}
	for _, id := range step.Exit {
		p := h.current[id]
		if p == nil {
			h.t.Fatalf("exit: no instance of %s", id)
		}
		p.exit(errors.New("exited"))
	}
	for _, id := range step.Unhealthy {
		p := h.current[id]
		if p == nil {
			h.t.Fatalf("unhealthy: no instance of %s", id)
		}
		p.unhealthy = true
	}
	h.actions = nil
}

func (h *coreHarness) check(label string, r *Reconciler, want fixtureExpect, shutdownErr error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if got, expected := groupActions(h.actions), groupActions(want.Actions); !reflect.DeepEqual(got, expected) {
		h.t.Errorf("%s: actions\n got  %v\n want %v", label, h.actions, want.Actions)
	}
	if want.Status != nil && !reflect.DeepEqual(h.status, *want.Status) {
		h.t.Errorf("%s: status\n got  %v\n want %v", label, h.status, *want.Status)
	}
	if want.Published != nil {
		if got := sortedKeys(h.public); !equalStrings(got, *want.Published) {
			h.t.Errorf("%s: published %v, want %v", label, got, *want.Published)
		}
	}
	if want.Instances != nil {
		r.stateMu.Lock()
		got := make([]string, 0, len(r.processes))
		for id := range r.processes {
			got = append(got, id)
		}
		r.stateMu.Unlock()
		sort.Strings(got)
		if !equalStrings(got, *want.Instances) {
			h.t.Errorf("%s: instances %v, want %v", label, got, *want.Instances)
		}
	}
	if want.ShutdownError != nil && (shutdownErr != nil) != *want.ShutdownError {
		h.t.Errorf("%s: shutdown error %v, want error %v", label, shutdownErr, *want.ShutdownError)
	}
}

// groupActions keeps each assignment's actions in order; the order across
// assignments is not part of the contract.
func groupActions(actions []fixtureAction) map[string][]string {
	grouped := map[string][]string{}
	for _, a := range actions {
		grouped[a.Assignment] = append(grouped[a.Assignment], a.String())
	}
	return grouped
}

func sortedKeys(m map[string]bool) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func equalStrings(a, b []string) bool {
	return len(a) == len(b) && (len(a) == 0 || reflect.DeepEqual(a, b))
}

func (h *coreHarness) record(a fixtureAction) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.actions = append(h.actions, a)
}

// ControlPlane.
func (h *coreHarness) Assignments(context.Context, string, []string) ([]Spec, string, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.fetchErr {
		return nil, "", errors.New("snapshot unavailable")
	}
	return append([]Spec(nil), h.snapshot...), "", nil
}

func (h *coreHarness) Report(_ context.Context, _, assignmentID string, report InstanceReport) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.status[assignmentID] = report.State
	return nil
}

// Endpoints.
func (h *coreHarness) Add(_ Spec, assignmentID string, _ []Endpoint) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.public[assignmentID] = true
}

func (h *coreHarness) Remove(_, assignmentID string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.public, assignmentID)
}

// Starter.
func (h *coreHarness) Start(_ context.Context, spec Spec) (Process, error) {
	h.record(fixtureAction{Op: "start", Assignment: spec.AssignmentID, Revision: spec.Revision})
	h.mu.Lock()
	defer h.mu.Unlock()
	mode := h.start[spec.AssignmentID]
	switch mode {
	case "", "ok", "partial":
	case "fail":
		return nil, errors.New("start failed")
	default:
		h.t.Fatalf("unknown start mode %q", mode)
	}
	p := &fixtureProcess{h: h, assignment: spec.AssignmentID, done: make(chan struct{})}
	h.current[spec.AssignmentID] = p
	if mode == "partial" {
		return p, errors.New("created but not ready")
	}
	return p, nil
}

func (h *coreHarness) policy(_ context.Context, f Failure) RestartDecision {
	h.record(fixtureAction{Op: "decide", Assignment: f.Spec.AssignmentID, Reason: f.Reason, Failures: f.Failures})
	h.mu.Lock()
	d := h.decision[f.Spec.AssignmentID]
	h.mu.Unlock()
	switch d.Action {
	case "", "permit":
		return RestartDecision{Action: RestartPermit}
	case "defer":
		return RestartDecision{Action: RestartDefer, RetryAfter: seconds(d.RetryAfter, 0)}
	case "deny":
		return RestartDecision{Action: RestartDeny}
	}
	h.t.Fatalf("unknown decision %q", d.Action)
	return RestartDecision{}
}

type fixtureProcess struct {
	h          *coreHarness
	assignment string
	once       sync.Once
	done       chan struct{}
	mu         sync.Mutex
	err        error
	unhealthy  bool
}

func (p *fixtureProcess) exit(err error) {
	p.mu.Lock()
	p.err = err
	p.mu.Unlock()
	p.once.Do(func() { close(p.done) })
}

func (p *fixtureProcess) Endpoints() []Endpoint {
	return []Endpoint{{Name: "default", Host: "127.0.0.1", Port: 8080}}
}
func (p *fixtureProcess) PID() int              { return 0 }
func (p *fixtureProcess) Done() <-chan struct{} { return p.done }
func (p *fixtureProcess) Err() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.err
}

func (p *fixtureProcess) Health() error {
	p.h.mu.Lock()
	defer p.h.mu.Unlock()
	if p.unhealthy {
		return errors.New("unhealthy")
	}
	return nil
}

func (p *fixtureProcess) Stop(context.Context) error {
	p.h.record(fixtureAction{Op: "stop", Assignment: p.assignment})
	p.h.mu.Lock()
	mode := p.h.stop[p.assignment]
	p.h.mu.Unlock()
	switch mode {
	case "", "ok":
		p.once.Do(func() { close(p.done) })
		return nil
	case "fail":
		return errors.New("stop failed")
	case "unconfirmed":
		return nil
	}
	p.h.t.Fatalf("unknown stop mode %q", mode)
	return nil
}
