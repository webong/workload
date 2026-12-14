// Package ocitest holds every oci engine to one contract. An engine's test calls Run with
// a harness; the fake engine and the Docker engine both run it.
package ocitest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/webong/workload/oci"
)

// Harness describes the engine under test.
type Harness struct {
	// New returns the engine. It is called once per subtest.
	New func(t *testing.T) oci.Engine
	// Image runs Entrypoint+Command as a long-lived process that stays up until stopped.
	Image      string
	Entrypoint []string
	Command    []string
	// ContainerPort is a port the process listens on, published to the host. Zero skips ports.
	ContainerPort int
	// Pull, when set, is pulled before the lifecycle test.
	Pull string
	// ExecCommand runs in the container and writes ExecOutput to stdout. Empty skips exec.
	ExecCommand []string
	ExecOutput  string
	// Shell says the image has a POSIX shell with sleep, grep, tr and kill. The
	// exec-terminate subtest needs it and is skipped without it, or when the engine does
	// not declare oci.CapExecTerminate.
	Shell bool
	// Timeout bounds each subtest. Default 2 minutes.
	Timeout time.Duration
	// Boundary, when set, is the boundary the engine must report: "container", or
	// "kernel" when its runtime is gVisor or a virtual machine.
	Boundary string
}

// Run runs the conformance suite.
func Run(t *testing.T, h Harness) {
	t.Helper()
	if h.Timeout == 0 {
		h.Timeout = 2 * time.Minute
	}
	t.Run("observe", func(t *testing.T) { testObserve(t, h) })
	t.Run("lifecycle", func(t *testing.T) { testLifecycle(t, h) })
	t.Run("validation", func(t *testing.T) { testValidation(t, h) })
	t.Run("not-found", func(t *testing.T) { testNotFound(t, h) })
	t.Run("cancellation", func(t *testing.T) { testCancellation(t, h) })
	t.Run("unsupported", func(t *testing.T) { testUnsupported(t, h) })
	t.Run("exec-terminate", func(t *testing.T) { testExecTerminate(t, h) })
	t.Run("events", func(t *testing.T) { testEvents(t, h) })
}

func ctxFor(t *testing.T, h Harness) context.Context {
	ctx, cancel := context.WithTimeout(t.Context(), h.Timeout)
	t.Cleanup(cancel)
	return ctx
}

// UniqueLabels returns ownership labels unique to one test run.
func UniqueLabels() map[string]string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return map[string]string{"test.workload.oci/run": hex.EncodeToString(b[:])}
}

// UniqueName returns a container name unique to one test run.
func UniqueName() string {
	var b [6]byte
	_, _ = rand.Read(b[:])
	return "oci-conformance-" + hex.EncodeToString(b[:])
}

func wantCode(t *testing.T, what string, err error, code oci.Code) {
	t.Helper()
	if got := oci.CodeOf(err); got != code {
		t.Fatalf("%s: code %q, want %q (err %v)", what, got, code, err)
	}
}

func testObserve(t *testing.T, h Harness) {
	e := h.New(t)
	obs, err := e.Observe(ctxFor(t, h), oci.ObserveRequest{Version: oci.Version})
	if err != nil {
		t.Fatal(err)
	}
	if obs.Version != oci.Version || !obs.Available || obs.Engine == "" || obs.ObservedAt.IsZero() {
		t.Fatalf("observation is incomplete: %+v", obs)
	}
	if obs.Boundary != "container" && obs.Boundary != "kernel" {
		t.Fatalf("boundary %q is not an engine boundary", obs.Boundary)
	}
	if h.Boundary != "" && obs.Boundary != h.Boundary {
		t.Fatalf("boundary is %q, want %q", obs.Boundary, h.Boundary)
	}
	if !obs.Has(oci.CapContainer) {
		t.Fatal("engine does not declare container.lifecycle")
	}
	implemented := oci.OptionalCapabilities(e)
	for _, c := range []oci.Capability{oci.CapNetwork, oci.CapVolume, oci.CapStats, oci.CapEvents} {
		if obs.Has(c) != slices.Contains(implemented, c) {
			t.Fatalf("capability %s declared=%v but implemented=%v", c, obs.Has(c), slices.Contains(implemented, c))
		}
	}
	for class, support := range obs.Enforcement {
		if support.Enforced == (support.Reason != "") {
			t.Fatalf("enforcement %s is inconsistent: %+v", class, support)
		}
		if !support.Enforced && support.Reason != "unsupported" && support.Reason != "permission" && support.Reason != "tool_missing" {
			t.Fatalf("enforcement %s has reason %q", class, support.Reason)
		}
	}
	if _, err := e.Observe(ctxFor(t, h), oci.ObserveRequest{Version: "workload.oci/v0"}); oci.CodeOf(err) != oci.CodeInvalid {
		t.Fatalf("an unknown contract version was accepted: %v", err)
	}
}

func (h Harness) spec(labels map[string]string) oci.ContainerSpec {
	s := oci.ContainerSpec{Name: UniqueName(), Image: h.Image, Entrypoint: h.Entrypoint, Command: h.Command,
		Environment: []oci.EnvVar{{Name: "OCI_CONFORMANCE", Value: "1"}}, Labels: labels}
	if h.ContainerPort != 0 {
		s.Ports = []oci.Port{{Name: "main", ContainerPort: h.ContainerPort, HostIP: "127.0.0.1"}}
	}
	return s
}

func testLifecycle(t *testing.T, h Harness) {
	e := h.New(t)
	ctx := ctxFor(t, h)
	obs, err := e.Observe(ctx, oci.ObserveRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if h.Pull != "" && obs.Has(oci.CapImagePull) {
		res, err := e.Pull(ctx, oci.PullRequest{Version: oci.Version, Image: h.Pull})
		if err != nil {
			t.Fatalf("pull: %v", err)
		}
		if res.Version != oci.Version || res.Image != h.Pull {
			t.Fatalf("pull result: %+v", res)
		}
	}
	labels := UniqueLabels()
	spec := h.spec(labels)
	created, err := e.Create(ctx, oci.CreateRequest{Version: oci.Version, Spec: spec})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	id := created.ID
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		_, _ = e.Remove(ctx, oci.RemoveRequest{ID: id, Force: true})
	})
	if created.Version != oci.Version || id == "" {
		t.Fatalf("create result: %+v", created)
	}
	if _, err := e.Create(ctx, oci.CreateRequest{Spec: spec}); oci.CodeOf(err) != oci.CodeConflict {
		t.Fatalf("a second container with the same name: %v", err)
	}
	got := inspect(t, ctx, e, id)
	if got.State.Running || got.Name != spec.Name || !containsLabels(got.Labels, labels) {
		t.Fatalf("created container: %+v", got)
	}
	if !got.Matches(spec) {
		t.Fatalf("created container does not match its launch: %+v", got)
	}
	if byName := inspect(t, ctx, e, spec.Name); byName.ID != id {
		t.Fatalf("inspect by name returned %s, want %s", byName.ID, id)
	}
	listed, err := e.List(ctx, oci.ListRequest{Labels: labels})
	if err != nil || len(listed.Containers) != 1 || listed.Containers[0].ID != id {
		t.Fatalf("list by labels: %+v %v", listed, err)
	}
	if named, err := e.List(ctx, oci.ListRequest{Name: spec.Name}); err != nil || len(named.Containers) != 1 {
		t.Fatalf("list by name: %+v %v", named, err)
	}
	other := maps.Clone(labels)
	other["test.workload.oci/run"] += "-other"
	if foreign, err := e.List(ctx, oci.ListRequest{Labels: other}); err != nil || len(foreign.Containers) != 0 {
		t.Fatalf("list matched a foreign label: %+v %v", foreign, err)
	}
	if _, err := e.Start(ctx, oci.StartRequest{ID: id}); err != nil {
		t.Fatalf("start: %v", err)
	}
	running := waitRunning(t, ctx, e, id)
	if h.ContainerPort != 0 {
		if len(running.Ports) != 1 || running.Ports[0].ContainerPort != h.ContainerPort || running.Ports[0].HostPort == 0 {
			t.Fatalf("published port: %+v", running.Ports)
		}
	}
	logs, err := e.Logs(ctx, oci.LogsRequest{ID: id, Tail: 5, MaxBytes: 1})
	if err != nil || len(logs.Data) > 1 || logs.Version != oci.Version {
		t.Fatalf("bounded logs: %d bytes %v", len(logs.Data), err)
	}
	if len(h.ExecCommand) > 0 && obs.Has(oci.CapExec) {
		out, err := e.Exec(ctx, oci.ExecRequest{ID: id, Command: h.ExecCommand, Timeout: 30 * time.Second})
		if err != nil || out.ExitCode != 0 || string(out.Stdout) != h.ExecOutput {
			t.Fatalf("exec: %+v %v", out, err)
		}
		out, err = e.Exec(ctx, oci.ExecRequest{ID: id, Command: h.ExecCommand, MaxBytes: 1})
		if err != nil || len(out.Stdout) > 1 || (len(h.ExecOutput) > 1 && !out.Truncated) {
			t.Fatalf("bounded exec: %+v %v", out, err)
		}
	}
	if _, err := e.Remove(ctx, oci.RemoveRequest{ID: id}); oci.CodeOf(err) != oci.CodeConflict {
		t.Fatalf("removing a running container without force: %v", err)
	}
	stopped, err := e.Stop(ctx, oci.StopRequest{ID: id, Timeout: 5 * time.Second})
	if err != nil || !stopped.Stopped || stopped.Absent {
		t.Fatalf("stop: %+v %v", stopped, err)
	}
	if after := inspect(t, ctx, e, id); after.State.Running {
		t.Fatalf("container still running after a confirmed stop: %+v", after.State)
	}
	if removed, err := e.Remove(ctx, oci.RemoveRequest{ID: id}); err != nil || removed.AlreadyAbsent {
		t.Fatalf("remove: %+v %v", removed, err)
	}
	if _, err := e.Inspect(ctx, oci.InspectRequest{ID: id}); !oci.IsNotFound(err) {
		t.Fatalf("inspect after remove: %v", err)
	}
	if again, err := e.Remove(ctx, oci.RemoveRequest{ID: id}); err != nil || !again.AlreadyAbsent {
		t.Fatalf("remove is not idempotent: %+v %v", again, err)
	}
	if gone, err := e.Stop(ctx, oci.StopRequest{ID: id}); err != nil || !gone.Stopped || !gone.Absent {
		t.Fatalf("stop of an absent container: %+v %v", gone, err)
	}
}

func containsLabels(have, want map[string]string) bool {
	for k, v := range want {
		if have[k] != v {
			return false
		}
	}
	return true
}

func inspect(t *testing.T, ctx context.Context, e oci.Engine, id string) oci.Container {
	t.Helper()
	res, err := e.Inspect(ctx, oci.InspectRequest{ID: id})
	if err != nil {
		t.Fatalf("inspect %s: %v", id, err)
	}
	if res.Version != oci.Version {
		t.Fatalf("inspect result version %q", res.Version)
	}
	return res.Container
}

func waitRunning(t *testing.T, ctx context.Context, e oci.Engine, id string) oci.Container {
	t.Helper()
	for {
		c := inspect(t, ctx, e, id)
		if c.State.Running && c.State.Status == oci.StatusRunning {
			return c
		}
		select {
		case <-ctx.Done():
			t.Fatalf("container never ran: %+v", c.State)
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func testValidation(t *testing.T, h Harness) {
	e := h.New(t)
	ctx := ctxFor(t, h)
	bad := h.spec(UniqueLabels())
	bad.Image = "Not A Reference"
	_, err := e.Create(ctx, oci.CreateRequest{Spec: bad})
	wantCode(t, "create with a malformed image", err, oci.CodeInvalid)
	_, err = e.Create(ctx, oci.CreateRequest{Version: "workload.oci/v9", Spec: h.spec(UniqueLabels())})
	wantCode(t, "create with an unknown version", err, oci.CodeInvalid)
	_, err = e.List(ctx, oci.ListRequest{})
	wantCode(t, "list without a filter", err, oci.CodeInvalid)
	_, err = e.Logs(ctx, oci.LogsRequest{ID: "x", Tail: oci.MaxLogTail + 1})
	wantCode(t, "logs beyond the tail bound", err, oci.CodeInvalid)
	_, err = e.Exec(ctx, oci.ExecRequest{ID: "x"})
	wantCode(t, "exec without a command", err, oci.CodeInvalid)
	_, err = e.Pull(ctx, oci.PullRequest{Image: "x@sha256:abc"})
	wantCode(t, "pull with a malformed digest", err, oci.CodeInvalid)
}

func testNotFound(t *testing.T, h Harness) {
	e := h.New(t)
	ctx := ctxFor(t, h)
	missing := UniqueName()
	_, err := e.Inspect(ctx, oci.InspectRequest{ID: missing})
	wantCode(t, "inspect a missing container", err, oci.CodeNotFound)
	_, err = e.Start(ctx, oci.StartRequest{ID: missing})
	wantCode(t, "start a missing container", err, oci.CodeNotFound)
	if res, err := e.Remove(ctx, oci.RemoveRequest{ID: missing}); err != nil || !res.AlreadyAbsent {
		t.Fatalf("remove a missing container: %+v %v", res, err)
	}
	if res, err := e.List(ctx, oci.ListRequest{Labels: UniqueLabels()}); err != nil || len(res.Containers) != 0 {
		t.Fatalf("list with unmatched labels: %+v %v", res, err)
	}
}

func testCancellation(t *testing.T, h Harness) {
	e := h.New(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	id := UniqueName()
	checks := map[string]func() error{
		"observe": func() error { _, err := e.Observe(ctx, oci.ObserveRequest{}); return err },
		"create":  func() error { _, err := e.Create(ctx, oci.CreateRequest{Spec: h.spec(UniqueLabels())}); return err },
		"start":   func() error { _, err := e.Start(ctx, oci.StartRequest{ID: id}); return err },
		"stop":    func() error { _, err := e.Stop(ctx, oci.StopRequest{ID: id}); return err },
		"remove":  func() error { _, err := e.Remove(ctx, oci.RemoveRequest{ID: id}); return err },
		"inspect": func() error { _, err := e.Inspect(ctx, oci.InspectRequest{ID: id}); return err },
		"list":    func() error { _, err := e.List(ctx, oci.ListRequest{Labels: UniqueLabels()}); return err },
		"logs":    func() error { _, err := e.Logs(ctx, oci.LogsRequest{ID: id}); return err },
		"exec":    func() error { _, err := e.Exec(ctx, oci.ExecRequest{ID: id, Command: []string{"true"}}); return err },
		"pull":    func() error { _, err := e.Pull(ctx, oci.PullRequest{Image: "example.invalid/never:1"}); return err },
	}
	for name, call := range checks {
		wantCode(t, name+" with a canceled context", call(), oci.CodeCanceled)
	}
	// A context that ends while an operation runs also stops it.
	short, stop := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer stop()
	<-short.Done()
	_, err := e.Inspect(short, oci.InspectRequest{ID: id})
	wantCode(t, "inspect after the deadline", err, oci.CodeCanceled)
}

func testUnsupported(t *testing.T, h Harness) {
	e := h.New(t)
	ctx := ctxFor(t, h)
	obs, err := e.Observe(ctx, oci.ObserveRequest{})
	if err != nil {
		t.Fatal(err)
	}
	optional := map[oci.Capability]func() error{
		oci.CapNetwork: func() error {
			_, err := oci.EnsureNetwork(ctx, e, oci.NetworkRequest{Name: UniqueName()})
			return err
		},
		oci.CapVolume: func() error {
			_, err := oci.EnsureVolume(ctx, e, oci.VolumeRequest{Name: UniqueName()})
			return err
		},
		oci.CapStats: func() error { _, err := oci.Stats(ctx, e, oci.StatsRequest{ID: UniqueName()}); return err },
		oci.CapEvents: func() error {
			now := time.Now()
			_, err := oci.Events(ctx, e, oci.EventsRequest{Labels: UniqueLabels(), Since: now.Add(-time.Second), Until: now})
			return err
		},
	}
	for c, call := range optional {
		if !obs.Has(c) {
			wantCode(t, string(c)+" on an engine that does not declare it", call(), oci.CodeUnsupported)
		}
	}
	// Every option the engine does not declare is refused before anything is created.
	probe := h.spec(UniqueLabels())
	candidates := []struct {
		cap   oci.Capability
		apply func(*oci.ContainerSpec)
	}{
		{oci.CapMountTmpfs, func(s *oci.ContainerSpec) { s.Mounts = []oci.Mount{{Type: oci.MountTmpfs, Target: "/scratch"}} }},
		{oci.CapDevices, func(s *oci.ContainerSpec) { s.Devices = []oci.Device{{Source: "/dev/null"}} }},
		{oci.CapReadOnlyRootFS, func(s *oci.ContainerSpec) { s.ReadOnly = true }},
		{oci.CapPIDsLimit, func(s *oci.ContainerSpec) { s.Resources.PIDs = 64 }},
		{oci.CapSecretEnv, func(s *oci.ContainerSpec) { s.Secrets = []oci.SecretRef{{Name: "TOKEN", Ref: "missing"}} }},
	}
	for _, c := range candidates {
		if obs.Has(c.cap) {
			continue
		}
		s := probe
		s.Name = UniqueName()
		c.apply(&s)
		_, err := e.Create(ctx, oci.CreateRequest{Spec: s})
		wantCode(t, "create needing "+string(c.cap), err, oci.CodeUnsupported)
		if res, err := e.List(ctx, oci.ListRequest{Name: s.Name}); err != nil || len(res.Containers) != 0 {
			t.Fatalf("a refused create left a container: %+v %v", res, err)
		}
	}
}

// testExecTerminate runs a command, and a child of it, past the exec's timeout, and
// confirms that the engine terminated both inside the container.
func testExecTerminate(t *testing.T, h Harness) {
	e := h.New(t)
	ctx := ctxFor(t, h)
	obs, err := e.Observe(ctx, oci.ObserveRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if !obs.Has(oci.CapExec, oci.CapExecTerminate) || !h.Shell {
		t.Skip("the engine does not declare container.exec.terminate, or the image has no shell")
	}
	created, err := e.Create(ctx, oci.CreateRequest{Spec: h.spec(UniqueLabels())})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	id := created.ID
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		_, _ = e.Remove(ctx, oci.RemoveRequest{ID: id, Force: true})
	})
	if _, err := e.Start(ctx, oci.StartRequest{ID: id}); err != nil {
		t.Fatalf("start: %v", err)
	}
	waitRunning(t, ctx, e, id)
	began := time.Now()
	_, err = e.Exec(ctx, oci.ExecRequest{ID: id, Timeout: 3 * time.Second,
		Command: []string{"sh", "-c", "touch /tmp/oci-exec-started; sleep 31 & sleep 30"}})
	wantCode(t, "an exec past its timeout", err, oci.CodeCanceled)
	if !errors.Is(err, oci.ErrExecTerminated) {
		t.Fatalf("the engine declares container.exec.terminate but did not confirm termination: %v", err)
	}
	if took := time.Since(began); took > 25*time.Second {
		t.Fatalf("the exec returned after %s, as if it waited for the command", took)
	}
	if out, err := e.Exec(ctx, oci.ExecRequest{ID: id, Command: []string{"test", "-f", "/tmp/oci-exec-started"}}); err != nil || out.ExitCode != 0 {
		t.Fatalf("the timed-out command never started, so its termination proves nothing: %+v %v", out, err)
	}
	out, err := e.Exec(ctx, oci.ExecRequest{ID: id, Command: []string{"sh", "-c",
		`for f in /proc/[0-9]*/cmdline; do tr '\0' ' ' < "$f" 2>/dev/null; echo; done`}})
	if err != nil || out.ExitCode != 0 {
		t.Fatalf("listing processes: %+v %v", out, err)
	}
	for _, line := range strings.Split(string(out.Stdout), "\n") {
		if f := strings.Fields(line); len(f) == 2 && f[0] == "sleep" && (f[1] == "30" || f[1] == "31") {
			t.Fatalf("a process of the timed-out exec remains: %q in\n%s", line, out.Stdout)
		}
	}
}

// testEvents runs a labeled container through its lifecycle beside a container with
// other labels, and reads the window back: every step of the first appears, in order,
// and nothing of the second.
func testEvents(t *testing.T, h Harness) {
	e := h.New(t)
	ctx := ctxFor(t, h)
	obs, err := e.Observe(ctx, oci.ObserveRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if !obs.Has(oci.CapEvents) {
		t.Skip("the engine does not declare events")
	}
	labels := UniqueLabels()
	foreign := maps.Clone(labels)
	foreign["test.workload.oci/run"] += "-other"
	since := time.Now().Add(-2 * time.Second)
	run := func(labels map[string]string, start bool) string {
		created, err := e.Create(ctx, oci.CreateRequest{Spec: h.spec(labels)})
		if err != nil {
			t.Fatalf("create: %v", err)
		}
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			_, _ = e.Remove(ctx, oci.RemoveRequest{ID: created.ID, Force: true})
		})
		if start {
			if _, err := e.Start(ctx, oci.StartRequest{ID: created.ID}); err != nil {
				t.Fatalf("start: %v", err)
			}
			waitRunning(t, ctx, e, created.ID)
			if res, err := e.Stop(ctx, oci.StopRequest{ID: created.ID, Timeout: 5 * time.Second}); err != nil || !res.Stopped {
				t.Fatalf("stop: %+v %v", res, err)
			}
		}
		if _, err := e.Remove(ctx, oci.RemoveRequest{ID: created.ID}); err != nil {
			t.Fatalf("remove: %v", err)
		}
		return created.ID
	}
	other := run(foreign, true)
	id := run(labels, true)
	until := time.Now().Add(2 * time.Second)
	res, err := oci.Events(ctx, e, oci.EventsRequest{Version: oci.Version, Labels: labels, Since: since, Until: until})
	if err != nil {
		t.Fatalf("events: %v", err)
	}
	if res.Version != oci.Version || res.Truncated {
		t.Fatalf("events result: %+v", res)
	}
	var seen []string
	for i, ev := range res.Events {
		if ev.ID != id {
			t.Fatalf("an event of another container (%s, foreign %s) matched the labels: %+v", ev.ID, other, ev)
		}
		if ev.Time.Before(since) || !ev.Time.Before(until) || (i > 0 && ev.Time.Before(res.Events[i-1].Time)) {
			t.Fatalf("event %+v is outside the window or out of order", ev)
		}
		switch ev.Action {
		case oci.EventCreate, oci.EventStart, oci.EventExit, oci.EventKill, oci.EventOOM, oci.EventStop, oci.EventDestroy:
		default:
			t.Fatalf("event action %q is not normalized", ev.Action)
		}
		if len(seen) == 0 || seen[len(seen)-1] != ev.Action {
			seen = append(seen, ev.Action)
		}
	}
	want := []string{oci.EventCreate, oci.EventStart, oci.EventExit, oci.EventDestroy}
	next := 0
	for _, a := range seen {
		if next < len(want) && a == want[next] {
			next++
		}
	}
	if next != len(want) {
		t.Fatalf("events %v do not show %v in order", seen, want)
	}
	limited, err := oci.Events(ctx, e, oci.EventsRequest{Labels: labels, Since: since, Until: until, Limit: 1})
	if err != nil || len(limited.Events) != 1 || !limited.Truncated || limited.Events[0].ID != res.Events[0].ID || limited.Events[0].Action != res.Events[0].Action {
		t.Fatalf("events with a limit of 1: %+v %v", limited, err)
	}
}
