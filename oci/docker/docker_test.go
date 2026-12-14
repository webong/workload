package docker_test

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/webong/workload/oci"
	"github.com/webong/workload/oci/docker"
	"github.com/webong/workload/oci/ocitest"
)

// scripted answers CLI calls by their first arguments and records them.
type scripted struct {
	mu      sync.Mutex
	calls   []docker.Command
	answers map[string]docker.Result
}

func (s *scripted) Run(ctx context.Context, c docker.Command) (docker.Result, error) {
	if err := ctx.Err(); err != nil {
		return docker.Result{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, c)
	args := slices.DeleteFunc(slices.Clone(c.Args), func(a string) bool { return a == "--context" || a == "ctx-a" })
	for n := len(args); n > 0; n-- {
		if res, ok := s.answers[strings.Join(args[:n], " ")]; ok {
			return res, nil
		}
	}
	return docker.Result{ExitCode: 1, Stderr: []byte("unexpected call: " + strings.Join(c.Args, " "))}, nil
}

const versionJSON = `{"Server":{"Version":"29.1.0","ApiVersion":"1.52","Os":"linux","Arch":"arm64"}}`

func infoJSON(memory bool, runtime string, rootless bool) string {
	sec := `"name=seccomp,profile=builtin"`
	if rootless {
		sec += `,"name=rootless"`
	}
	m := "false"
	if memory {
		m = "true"
	}
	return `{"OSType":"linux","Architecture":"aarch64","MemoryLimit":` + m + `,"CpuCfsQuota":true,"PidsLimit":true,"SecurityOptions":[` + sec + `],"DefaultRuntime":"` + runtime + `"}`
}

func newScripted(info string) *scripted {
	return &scripted{answers: map[string]docker.Result{
		"version": {Stdout: []byte(versionJSON)},
		"info":    {Stdout: []byte("WARNING: something\n" + info)},
	}}
}

func TestObservationReportsWhatTheDaemonProvides(t *testing.T) {
	r := newScripted(infoJSON(true, "runc", false))
	obs, err := docker.New(docker.Config{Runner: r, Context: "ctx-a"}).Observe(t.Context(), oci.ObserveRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if !obs.Available || obs.Boundary != "container" || obs.Arch != "arm64" || obs.OS != "linux" || obs.Rootless {
		t.Fatalf("observation: %+v", obs)
	}
	if !obs.Has(oci.CapMemoryLimit, oci.CapStats, oci.CapNetwork, oci.CapVolume, oci.CapEvents) {
		t.Fatalf("capabilities: %v", obs.Capabilities)
	}
	if obs.Enforcement["process"].Enforced || !obs.Enforcement["resources.memoryBytes"].Enforced || obs.Enforcement["network.proxy"].Enforced {
		t.Fatalf("enforcement: %+v", obs.Enforcement)
	}
	if r.calls[0].Args[0] != "--context" || r.calls[0].Args[1] != "ctx-a" {
		t.Fatalf("context not selected per invocation: %v", r.calls[0].Args)
	}

	r = newScripted(infoJSON(false, "runsc", true))
	obs, _ = docker.New(docker.Config{Runner: r}).Observe(t.Context(), oci.ObserveRequest{})
	if obs.Boundary != "kernel" || !obs.Rootless || obs.Has(oci.CapMemoryLimit) || obs.Enforcement["resources.memoryBytes"] != (oci.Enforcement{Reason: "permission"}) {
		t.Fatalf("gVisor rootless observation: %+v", obs)
	}
}

func TestUnreachableDaemonIsAnObservationNotAnError(t *testing.T) {
	r := &scripted{answers: map[string]docker.Result{"version": {ExitCode: 1, Stderr: []byte("Cannot connect to the Docker daemon at unix:///var/run/docker.sock. Is the docker daemon running?")}}}
	obs, err := docker.New(docker.Config{Runner: r}).Observe(t.Context(), oci.ObserveRequest{})
	if err != nil || obs.Available || obs.Error == "" {
		t.Fatalf("observation %+v err %v", obs, err)
	}
	_, err = docker.New(docker.Config{Runner: r}).Create(t.Context(), oci.CreateRequest{Spec: oci.ContainerSpec{Name: "a", Image: "app:1"}})
	if oci.CodeOf(err) != oci.CodeUnavailable {
		t.Fatalf("create on an unreachable daemon: %v", err)
	}
}

func TestCreateArgumentsCarryNoSecretValues(t *testing.T) {
	r := newScripted(infoJSON(true, "runc", false))
	r.answers["create"] = docker.Result{Stdout: []byte("Unable to find image\nabc123\n")}
	e := docker.New(docker.Config{Runner: r, Secrets: func(_ context.Context, ref string) (string, error) {
		if ref != "vault:token" {
			t.Fatalf("resolved %q", ref)
		}
		return "s3cr3t", nil
	}})
	spec := oci.ContainerSpec{
		Name: "app", Image: "ghcr.io/o/app:1", Entrypoint: []string{"/app", "--flag"}, Command: []string{"serve"},
		Environment: []oci.EnvVar{{Name: "MODE", Value: "one"}}, Secrets: []oci.SecretRef{{Name: "TOKEN", Ref: "vault:token"}},
		Ports:   []oci.Port{{ContainerPort: 8080, HostIP: "127.0.0.1"}, {ContainerPort: 53, Protocol: "udp", HostIP: "::1", HostPort: 5353}, {ContainerPort: 9090}},
		Mounts:  []oci.Mount{{Type: oci.MountBind, Source: "/srv/a,b", Target: "/data", ReadOnly: true}, {Type: oci.MountTmpfs, Target: "/tmp"}},
		Devices: []oci.Device{{Source: "/dev/fuse", Permissions: "rw"}}, Resources: oci.Resources{MemoryBytes: 64 << 20, MilliCPU: 250, PIDs: 32},
		Network: "none", ReadOnly: true, User: "1000:1000", WorkingDir: "/srv", Labels: map[string]string{"b.example/x": "2", "a.example/y": "1"},
	}
	spec.Ports = nil // a network of none publishes nothing
	res, err := e.Create(t.Context(), oci.CreateRequest{Spec: spec})
	if err != nil || res.ID != "abc123" {
		t.Fatalf("create: %+v %v", res, err)
	}
	create := r.calls[len(r.calls)-1]
	joined := strings.Join(create.Args, " ")
	if strings.Contains(joined, "s3cr3t") || !slices.Contains(create.Env, "TOKEN=s3cr3t") {
		t.Fatalf("secret placement: args=%q env=%q", joined, create.Env)
	}
	for _, want := range []string{
		"--security-opt no-new-privileges", "--label a.example/y=1 --label b.example/x=2", "--env MODE=one --env TOKEN",
		`--mount type=bind,"source=/srv/a,b",target=/data,readonly`, "--mount type=tmpfs,target=/tmp", "--device /dev/fuse:/dev/fuse:rw",
		"--memory 67108864", "--cpus 0.250", "--pids-limit 32", "--network none", "--read-only", "--workdir /srv", "--user 1000:1000",
		"--entrypoint /app -- ghcr.io/o/app:1 --flag serve",
	} {
		if !strings.Contains(joined, want) {
			t.Errorf("create arguments lack %q:\n%s", want, joined)
		}
	}
}

func TestPublishArguments(t *testing.T) {
	args := strings.Join(docker.CreateArgs(oci.ContainerSpec{Name: "a", Image: "a", Ports: []oci.Port{
		{ContainerPort: 8080, HostIP: "127.0.0.1"}, {ContainerPort: 53, Protocol: "udp", HostIP: "::1", HostPort: 5353}, {ContainerPort: 9090}, {ContainerPort: 7, HostPort: 7007},
	}}), " ")
	for _, want := range []string{"--publish 127.0.0.1::8080", "--publish [::1]:5353:53/udp", "--publish 9090", "--publish 7007:7"} {
		if !strings.Contains(args, want) {
			t.Errorf("missing %q in %s", want, args)
		}
	}
}

func TestErrorClassification(t *testing.T) {
	for stderr, code := range map[string]oci.Code{
		"Error response from daemon: No such container: x":                                oci.CodeNotFound,
		"Error: No such object: x":                                                        oci.CodeNotFound,
		`Error response from daemon: Conflict. The container name "/a" is already in use`: oci.CodeConflict,
		"Error response from daemon: cannot remove container: container is running: stop the container before removing or force remove": oci.CodeConflict,
		"error during connect: Get http://...":                                            oci.CodeUnavailable,
		"Error response from daemon: pull access denied for x, repository does not exist": oci.CodeNotFound,
		"something odd": oci.CodeFailed,
	} {
		r := &scripted{answers: map[string]docker.Result{"container inspect": {ExitCode: 1, Stderr: []byte(stderr)}}}
		_, err := docker.New(docker.Config{Runner: r}).Inspect(t.Context(), oci.InspectRequest{ID: "x"})
		if oci.CodeOf(err) != code {
			t.Errorf("%q: %v, want %s", stderr, err, code)
		}
	}
}

func TestStopIsConfirmedOnlyByInspection(t *testing.T) {
	r := &scripted{answers: map[string]docker.Result{
		"stop":              {Stdout: []byte("x")},
		"container inspect": {Stdout: []byte(`{"Id":"x","Name":"/a","State":{"Status":"running","Running":true}}`)},
	}}
	res, err := docker.New(docker.Config{Runner: r}).Stop(t.Context(), oci.StopRequest{ID: "x"})
	if err != nil || res.Stopped {
		t.Fatalf("a container still running was reported stopped: %+v %v", res, err)
	}
	r.answers["stop"] = docker.Result{ExitCode: 1, Stderr: []byte("error during connect")}
	if _, err := docker.New(docker.Config{Runner: r}).Stop(t.Context(), oci.StopRequest{ID: "x"}); oci.CodeOf(err) != oci.CodeUnavailable {
		t.Fatalf("a transport failure: %v", err)
	}
}

func TestInspectProjection(t *testing.T) {
	b, err := os.ReadFile("testdata/inspect.json")
	if err != nil {
		t.Fatal(err)
	}
	r := &scripted{answers: map[string]docker.Result{"container inspect": {Stdout: b}}}
	res, err := docker.New(docker.Config{Runner: r}).Inspect(t.Context(), oci.InspectRequest{ID: "abc"})
	if err != nil {
		t.Fatal(err)
	}
	c := res.Container
	if c.Name != "app" || c.Resources != (oci.Resources{MemoryBytes: 134217728, MilliCPU: 500, PIDs: 128}) || !c.State.Running ||
		c.State.Health != "healthy" || len(c.Ports) != 1 || c.Ports[0].HostPort != 32768 || c.EnvDigests["MODE"] != oci.EnvDigest("one") ||
		len(c.Mounts) != 2 || c.Mounts[1] != (oci.Mount{Type: "volume", Source: "cache", Target: "/cache"}) || c.State.StartedAt.IsZero() {
		t.Fatalf("projection: %+v", c)
	}
	if strings.Contains(string(mustJSON(t, c)), "s3cr3t") {
		t.Fatal("the projection carries an environment value")
	}
}

func mustJSON(t *testing.T, v any) []byte {
	t.Helper()
	b, err := jsonMarshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// ---- real daemon ----

func dockerBinary() string {
	if b := os.Getenv("WORKLOAD_TEST_DOCKER_BINARY"); b != "" {
		return b
	}
	return "docker"
}

// requireDocker skips the test unless a Docker daemon answers, or fails it when
// WORKLOAD_TEST_REQUIRE_DOCKER is set.
func requireDocker(t *testing.T) docker.Config {
	t.Helper()
	if testing.Short() {
		t.Skip("short mode")
	}
	cfg := docker.Config{Binary: dockerBinary(), Context: os.Getenv("WORKLOAD_TEST_DOCKER_CONTEXT")}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	args := []string{"version", "--format", "{{.Server.Version}}"}
	if cfg.Context != "" {
		args = append([]string{"--context", cfg.Context}, args...)
	}
	if out, err := exec.CommandContext(ctx, cfg.Binary, args...).CombinedOutput(); err != nil {
		if os.Getenv("WORKLOAD_TEST_REQUIRE_DOCKER") != "" {
			t.Fatalf("Docker is required but unavailable: %v: %s", err, strings.TrimSpace(string(out)))
		}
		t.Skipf("Docker is unavailable: %v: %s", err, strings.TrimSpace(string(out)))
	}
	return cfg
}

func conformanceImage() string {
	if i := os.Getenv("WORKLOAD_TEST_OCI_IMAGE"); i != "" {
		return i
	}
	return "busybox:1.36.1"
}

func TestDockerConformance(t *testing.T) {
	cfg := requireDocker(t)
	image := conformanceImage()
	ocitest.Run(t, ocitest.Harness{
		New:           func(*testing.T) oci.Engine { return docker.New(cfg) },
		Image:         image,
		Pull:          image,
		Entrypoint:    []string{"httpd"},
		Command:       []string{"-f", "-p", "8080"},
		ContainerPort: 8080,
		ExecCommand:   []string{"echo", "hello"},
		ExecOutput:    "hello\n",
		Shell:         true,
		Timeout:       3 * time.Minute,
		Boundary:      os.Getenv("WORKLOAD_TEST_BOUNDARY"),
	})
}

func TestDockerSecretReachesOnlyTheContainer(t *testing.T) {
	cfg := requireDocker(t)
	cfg.Secrets = func(context.Context, string) (string, error) { return "value-from-resolver", nil }
	e := docker.New(cfg)
	ctx := t.Context()
	if _, err := e.Pull(ctx, oci.PullRequest{Image: conformanceImage()}); err != nil {
		t.Fatal(err)
	}
	spec := oci.ContainerSpec{Name: ocitest.UniqueName(), Image: conformanceImage(), Entrypoint: []string{"sleep"}, Command: []string{"300"},
		Secrets: []oci.SecretRef{{Name: "TOKEN", Ref: "test:token"}}, Labels: ocitest.UniqueLabels(), Network: "none",
		ReadOnly: true, Resources: oci.Resources{MemoryBytes: 32 << 20, PIDs: 64}} // under gVisor the sandbox's own threads count too
	created, err := e.Create(ctx, oci.CreateRequest{Spec: spec})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = e.Remove(context.Background(), oci.RemoveRequest{ID: created.ID, Force: true}) })
	if _, err := e.Start(ctx, oci.StartRequest{ID: created.ID}); err != nil {
		t.Fatal(err)
	}
	out, err := e.Exec(ctx, oci.ExecRequest{ID: created.ID, Command: []string{"sh", "-c", "printf %s \"$TOKEN\""}})
	if err != nil || string(out.Stdout) != "value-from-resolver" {
		t.Fatalf("exec: %+v %v", out, err)
	}
	got, err := e.Inspect(ctx, oci.InspectRequest{ID: created.ID})
	if err != nil || !got.Container.Matches(spec) || got.Container.EnvDigests["TOKEN"] != oci.EnvDigest("value-from-resolver") {
		t.Fatalf("inspect: %+v %v", got, err)
	}
	began := time.Now()
	_, err = e.Exec(ctx, oci.ExecRequest{ID: created.ID, Command: []string{"sleep", "30"}, Timeout: 300 * time.Millisecond})
	if oci.CodeOf(err) != oci.CodeCanceled || time.Since(began) > 10*time.Second {
		t.Fatalf("an exec past its timeout: %v after %s", err, time.Since(began))
	}
	stats, err := oci.Stats(ctx, e, oci.StatsRequest{ID: created.ID})
	if err != nil || stats.MemoryLimitBytes != 32<<20 {
		t.Fatalf("stats: %+v %v", stats, err)
	}
}

// A real created container shows the limits it was asked for, so they stay enforced.
func TestDockerCreatedContainerShowsItsLimits(t *testing.T) {
	cfg := requireDocker(t)
	e := docker.New(cfg)
	ctx := t.Context()
	obs, err := e.Observe(ctx, oci.ObserveRequest{})
	if err != nil || !obs.Available {
		t.Fatalf("observe: %+v %v", obs, err)
	}
	if _, err := e.Pull(ctx, oci.PullRequest{Image: conformanceImage()}); err != nil {
		t.Fatal(err)
	}
	spec := oci.ContainerSpec{Name: ocitest.UniqueName(), Image: conformanceImage(), Entrypoint: []string{"sleep"}, Command: []string{"60"},
		Labels: ocitest.UniqueLabels(), Network: "none", ReadOnly: true, Resources: oci.Resources{MemoryBytes: 32 << 20, PIDs: 16}}
	created, err := e.Create(ctx, oci.CreateRequest{Spec: spec})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = e.Remove(context.Background(), oci.RemoveRequest{ID: created.ID, Force: true}) })
	got, err := e.Inspect(ctx, oci.InspectRequest{ID: created.ID})
	if err != nil {
		t.Fatal(err)
	}
	enf, err := oci.EnforcementFor(obs, spec, &got.Container)
	if err != nil || enf.Boundary != obs.Boundary {
		t.Fatalf("enforcement %+v %v", enf, err)
	}
	for _, class := range []string{"network.none", "resources.memoryBytes", "resources.pids", "process"} {
		if want := obs.Enforcement[class].Enforced || class == "process"; enf.Classes[class].Enforced != want {
			t.Errorf("%s: enforced %v, engine says %v", class, enf.Classes[class].Enforced, want)
		}
	}
}

// blocking runs exec calls of "sleep" until their context ends and hands the rest to next.
type blocking struct{ next docker.Runner }

func (b blocking) Run(ctx context.Context, c docker.Command) (docker.Result, error) {
	if slices.Contains(c.Args, "exec") && slices.Contains(c.Args, "sleep") {
		<-ctx.Done()
		return docker.Result{}, ctx.Err()
	}
	return b.next.Run(ctx, c)
}

func TestExecPastItsTimeoutTerminatesTheCommand(t *testing.T) {
	r := &scripted{answers: map[string]docker.Result{
		"container inspect":              {Stdout: []byte(`{"Id":"c1","Name":"/a","State":{"Status":"running","Running":true}}`)},
		"exec --user 1000 c1 /bin/sh -c": {Stdout: []byte("terminated\n")},
	}}
	e := docker.New(docker.Config{Runner: blocking{r}, Context: "ctx-a"})
	_, err := e.Exec(t.Context(), oci.ExecRequest{ID: "c1", User: "1000", Command: []string{"sleep", "30"}, Timeout: 50 * time.Millisecond})
	if oci.CodeOf(err) != oci.CodeCanceled || !errors.Is(err, oci.ErrExecTerminated) {
		t.Fatalf("a confirmed termination: %v", err)
	}
	var marker string
	for _, c := range r.calls {
		if i := slices.Index(c.Args, "/bin/sh"); i >= 0 {
			marker = c.Args[len(c.Args)-1]
			if c.Args[0] != "--context" {
				t.Fatalf("the terminating exec ignores the context: %q", c.Args)
			}
		}
	}
	if !strings.HasPrefix(marker, "WORKLOAD_OCI_EXEC=") {
		t.Fatalf("no terminating exec ran: %+v", r.calls)
	}
	r.answers["exec --user 1000 c1 /bin/sh -c"] = docker.Result{ExitCode: 126, Stderr: []byte("OCI runtime exec failed: exec: \"/bin/sh\": no such file")}
	_, err = e.Exec(t.Context(), oci.ExecRequest{ID: "c1", User: "1000", Command: []string{"sleep", "30"}, Timeout: 50 * time.Millisecond})
	if oci.CodeOf(err) != oci.CodeCanceled || errors.Is(err, oci.ErrExecTerminated) || !strings.Contains(err.Error(), "may still be running") {
		t.Fatalf("an image without a shell: %v", err)
	}
}

func TestEventsAreBoundedNormalizedAndLabeled(t *testing.T) {
	since := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	until := since.Add(time.Minute)
	at := func(sec int) string {
		return strconv.FormatInt(since.Add(time.Duration(sec)*time.Second).UnixNano(), 10)
	}
	ev := func(id, action string, sec int, attrs string) string {
		return `{"status":"` + action + `","id":"` + id + `","Type":"container","Action":"` + action + `","Actor":{"ID":"` + id +
			`","Attributes":{` + attrs + `}},"scope":"local","time":0,"timeNano":` + at(sec) + `}`
	}
	lines := strings.Join([]string{
		ev("c1", "create", 1, `"name":"a","run":"x"`),
		ev("c1", "attach", 2, `"name":"a","run":"x"`),
		ev("c1", "start", 3, `"name":"a","run":"x"`),
		ev("c1", "exec_start: sh -c true", 3, `"name":"a","run":"x"`),
		ev("c1", "die", 4, `"name":"a","run":"x","exitCode":"143"`),
		ev("c2", "start", 4, `"name":"b","run":"y"`),
		ev("c1", "stop", 5, `"name":"a","run":"x"`),
		ev("c1", "destroy", 6, `"name":"a","run":"x"`),
		ev("c1", "start", 120, `"name":"a","run":"x"`),
		`{"Type":"network","Action":"connect","Actor":{"ID":"n1"},"timeNano":` + at(2) + `}`,
	}, "\n")
	r := newScripted(infoJSON(true, "runc", false))
	r.answers["events"] = docker.Result{Stdout: []byte(lines)}
	e := docker.New(docker.Config{Runner: r, Context: "ctx-a"})
	res, err := oci.Events(t.Context(), e, oci.EventsRequest{Labels: map[string]string{"run": "x"}, Since: since, Until: until})
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, ev := range res.Events {
		got = append(got, ev.ID+":"+ev.Action)
	}
	if strings.Join(got, " ") != "c1:create c1:start c1:exit c1:stop c1:destroy" || res.Truncated {
		t.Fatalf("events: %v %+v", got, res)
	}
	if ex := res.Events[2]; ex.Raw != "die" || ex.Name != "a" || ex.ExitCode == nil || *ex.ExitCode != 143 || !ex.Time.Equal(since.Add(4*time.Second)) {
		t.Fatalf("exit event: %+v", ex)
	}
	args := strings.Join(r.calls[len(r.calls)-1].Args, " ")
	if !strings.Contains(args, "events --since 1796810400.000000000 --until 1796810460.000000000 --filter type=container --filter label=run=x --format {{json .}}") {
		t.Fatalf("events arguments: %s", args)
	}
	r.answers["events"] = docker.Result{Stdout: []byte(lines[:len(lines)-20]), Truncated: true}
	res, err = oci.Events(t.Context(), e, oci.EventsRequest{Labels: map[string]string{"run": "x"}, Since: since, Until: until})
	if err != nil || !res.Truncated || len(res.Events) != 5 {
		t.Fatalf("events from cut-off output: %+v %v", res, err)
	}
	res, err = oci.Events(t.Context(), e, oci.EventsRequest{Labels: map[string]string{"run": "x"}, Since: since, Until: until, Limit: 2})
	if err != nil || len(res.Events) != 2 || !res.Truncated {
		t.Fatalf("limited events: %+v %v", res, err)
	}
}
