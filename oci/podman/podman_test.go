package podman_test

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/webong/workload/oci"
	"github.com/webong/workload/oci/ocitest"
	"github.com/webong/workload/oci/podman"
)

// scripted answers CLI calls by their first arguments and records them.
type scripted struct {
	mu      sync.Mutex
	calls   []podman.Command
	answers map[string]podman.Result
}

func (s *scripted) Run(ctx context.Context, c podman.Command) (podman.Result, error) {
	if err := ctx.Err(); err != nil {
		return podman.Result{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, c)
	args := slices.DeleteFunc(slices.Clone(c.Args), func(a string) bool { return a == "--connection" || a == "machine-a" })
	for n := len(args); n > 0; n-- {
		if res, ok := s.answers[strings.Join(args[:n], " ")]; ok {
			return res, nil
		}
	}
	return podman.Result{ExitCode: 125, Stderr: []byte("unexpected call: " + strings.Join(c.Args, " "))}, nil
}

func infoJSON(rootless bool, cgroup string, controllers []string, runtime string) string {
	b, _ := json.Marshal(map[string]any{
		"host": map[string]any{
			"arch": "arm64", "os": "linux", "cgroupVersion": cgroup, "cgroupControllers": controllers,
			"ociRuntime": map[string]any{"name": runtime}, "security": map[string]any{"rootless": rootless},
		},
		"version": map[string]any{"Version": "5.6.1"},
	})
	return string(b)
}

func newScripted(info string) *scripted {
	return &scripted{answers: map[string]podman.Result{"info": {Stdout: []byte(info)}}}
}

func TestObservationReportsWhatTheHostProvides(t *testing.T) {
	r := newScripted(infoJSON(false, "v2", []string{"cpuset", "cpu", "io", "memory", "pids"}, "crun"))
	obs, err := podman.New(podman.Config{Runner: r, Connection: "machine-a"}).Observe(t.Context(), oci.ObserveRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if !obs.Available || obs.Engine != "podman" || obs.EngineVersion != "5.6.1" || obs.Boundary != "container" || obs.OS != "linux" || obs.Arch != "arm64" || obs.Rootless {
		t.Fatalf("observation: %+v", obs)
	}
	if !obs.Has(oci.CapMemoryLimit, oci.CapCPULimit, oci.CapPIDsLimit, oci.CapNoNewPrivileges, oci.CapNetwork, oci.CapVolume, oci.CapStats, oci.CapEvents) {
		t.Fatalf("capabilities: %v", obs.Capabilities)
	}
	if r.calls[0].Args[0] != "--connection" || r.calls[0].Args[1] != "machine-a" {
		t.Fatalf("connection not selected per invocation: %v", r.calls[0].Args)
	}

	// Rootless on cgroup v2 has only the controllers delegated to the user.
	r = newScripted(infoJSON(true, "v2", []string{"memory", "pids"}, "crun"))
	obs, _ = podman.New(podman.Config{Runner: r}).Observe(t.Context(), oci.ObserveRequest{})
	if !obs.Rootless || !obs.Has(oci.CapMemoryLimit, oci.CapPIDsLimit) || obs.Has(oci.CapCPULimit) ||
		obs.Enforcement["resources.milliCpu"] != (oci.Enforcement{Reason: "permission"}) || len(obs.Limitations) != 1 {
		t.Fatalf("rootless observation: %+v", obs)
	}

	// Rootless on cgroup v1 has no limits; a VM runtime is a kernel boundary.
	r = newScripted(infoJSON(true, "v1", []string{"memory", "pids", "cpu"}, "krun"))
	obs, _ = podman.New(podman.Config{Runner: r}).Observe(t.Context(), oci.ObserveRequest{})
	if obs.Boundary != "kernel" || obs.Has(oci.CapMemoryLimit) || obs.Has(oci.CapPIDsLimit) || obs.Enforcement["resources.pids"].Enforced {
		t.Fatalf("cgroup v1 rootless libkrun observation: %+v", obs)
	}
}

func TestUnreachableMachineIsAnObservationNotAnError(t *testing.T) {
	r := &scripted{answers: map[string]podman.Result{"info": {ExitCode: 125, Stderr: []byte("Cannot connect to Podman. Please verify your connection to the Linux system using `podman system connection list`, or try `podman machine init` and `podman machine start` to manage a new Linux VM\nError: unable to connect to Podman socket")}}}
	obs, err := podman.New(podman.Config{Runner: r}).Observe(t.Context(), oci.ObserveRequest{})
	if err != nil || obs.Available || obs.Error == "" {
		t.Fatalf("observation %+v err %v", obs, err)
	}
	_, err = podman.New(podman.Config{Runner: r}).Create(t.Context(), oci.CreateRequest{Spec: oci.ContainerSpec{Name: "a", Image: "app:1"}})
	if oci.CodeOf(err) != oci.CodeUnavailable {
		t.Fatalf("create on an unreachable machine: %v", err)
	}
}

func TestCreateArgumentsCarryNoSecretValues(t *testing.T) {
	r := newScripted(infoJSON(false, "v2", []string{"cpu", "memory", "pids"}, "crun"))
	r.answers["create"] = podman.Result{Stdout: []byte("abc123\n")}
	e := podman.New(podman.Config{Runner: r, Secrets: func(_ context.Context, ref string) (string, error) {
		if ref != "vault:token" {
			t.Fatalf("resolved %q", ref)
		}
		return "s3cr3t", nil
	}})
	spec := oci.ContainerSpec{
		Name: "app", Image: "ghcr.io/o/app:1", Entrypoint: []string{"/app", "--flag"}, Command: []string{"serve"},
		Environment: []oci.EnvVar{{Name: "MODE", Value: "one"}}, Secrets: []oci.SecretRef{{Name: "TOKEN", Ref: "vault:token"}},
		Mounts:  []oci.Mount{{Type: oci.MountBind, Source: "/srv/a,b", Target: "/data", ReadOnly: true}, {Type: oci.MountTmpfs, Target: "/tmp"}},
		Devices: []oci.Device{{Source: "/dev/fuse", Permissions: "rw"}}, Resources: oci.Resources{MemoryBytes: 64 << 20, MilliCPU: 250, PIDs: 32},
		Network: "none", ReadOnly: true, User: "1000:1000", WorkingDir: "/srv", Labels: map[string]string{"b.example/x": "2", "a.example/y": "1"},
	}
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
		`--entrypoint ["/app","--flag"] -- ghcr.io/o/app:1 serve`,
	} {
		if !strings.Contains(joined, want) {
			t.Errorf("create arguments lack %q:\n%s", want, joined)
		}
	}
}

func TestPublishArguments(t *testing.T) {
	args := strings.Join(podman.CreateArgs(oci.ContainerSpec{Name: "a", Image: "a", Ports: []oci.Port{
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
		`Error: no such container x`:                                       oci.CodeNotFound,
		`Error: no container with name or ID "x" found: no such container`: oci.CodeNotFound,
		`Error: creating container storage: the container name "a" is already in use by 0123. You have to remove that container to be able to reuse that name: that name is already in use`: oci.CodeConflict,
		`Error: cannot remove container 0123 as it is running - running or paused containers cannot be removed without force: container state improper`:                                     oci.CodeConflict,
		"Cannot connect to Podman. Please verify your connection":                            oci.CodeUnavailable,
		"Error: initializing source docker://x:1: reading manifest 1 in x: manifest unknown": oci.CodeNotFound,
		"something odd": oci.CodeFailed,
	} {
		r := &scripted{answers: map[string]podman.Result{"container inspect": {ExitCode: 125, Stderr: []byte(stderr)}}}
		_, err := podman.New(podman.Config{Runner: r}).Inspect(t.Context(), oci.InspectRequest{ID: "x"})
		if oci.CodeOf(err) != code {
			t.Errorf("%q: %v, want %s", stderr, err, code)
		}
	}
}

func TestStopIsConfirmedOnlyByInspection(t *testing.T) {
	r := &scripted{answers: map[string]podman.Result{
		"stop":              {Stdout: []byte("x")},
		"container inspect": {Stdout: []byte(`{"Id":"x","Name":"a","State":{"Status":"stopping","Running":true}}`)},
	}}
	res, err := podman.New(podman.Config{Runner: r}).Stop(t.Context(), oci.StopRequest{ID: "x"})
	if err != nil || res.Stopped {
		t.Fatalf("a container still stopping was reported stopped: %+v %v", res, err)
	}
}

func TestListByNameIsExact(t *testing.T) {
	r := &scripted{answers: map[string]podman.Result{
		"container inspect --format {{json .}} app":     {Stdout: []byte(`{"Id":"0123","Name":"app","Config":{"Labels":{"owner":"a"}},"State":{"Status":"running","Running":true}}`)},
		"container inspect --format {{json .}} 0123":    {Stdout: []byte(`{"Id":"0123","Name":"app","Config":{"Labels":{"owner":"a"}},"State":{"Status":"running","Running":true}}`)},
		"container inspect --format {{json .}} ap":      {Stdout: []byte(`{"Id":"0123","Name":"app","Config":{"Labels":{"owner":"a"}},"State":{"Status":"running","Running":true}}`)},
		"container inspect --format {{json .}} missing": {ExitCode: 125, Stderr: []byte("Error: no such container missing")},
	}}
	e := podman.New(podman.Config{Runner: r})
	if res, err := e.List(t.Context(), oci.ListRequest{Name: "app"}); err != nil || len(res.Containers) != 1 {
		t.Fatalf("list by name: %+v %v", res, err)
	}
	// "ap" resolves to the container by ID prefix, which is not a name match.
	if res, err := e.List(t.Context(), oci.ListRequest{Name: "ap"}); err != nil || len(res.Containers) != 0 {
		t.Fatalf("list by a name prefix: %+v %v", res, err)
	}
	if res, err := e.List(t.Context(), oci.ListRequest{Name: "app", Labels: map[string]string{"owner": "b"}}); err != nil || len(res.Containers) != 0 {
		t.Fatalf("list by name with another owner: %+v %v", res, err)
	}
	if res, err := e.List(t.Context(), oci.ListRequest{Name: "missing"}); err != nil || len(res.Containers) != 0 {
		t.Fatalf("list a missing name: %+v %v", res, err)
	}
}

func TestInspectProjection(t *testing.T) {
	b, err := os.ReadFile("testdata/inspect.json")
	if err != nil {
		t.Fatal(err)
	}
	r := &scripted{answers: map[string]podman.Result{"container inspect": {Stdout: b}}}
	res, err := podman.New(podman.Config{Runner: r}).Inspect(t.Context(), oci.InspectRequest{ID: "abc"})
	if err != nil {
		t.Fatal(err)
	}
	c := res.Container
	if c.Name != "app" || c.Image != "docker.io/library/busybox:1.36.1" || c.Resources != (oci.Resources{MemoryBytes: 134217728, MilliCPU: 500, PIDs: 128}) ||
		c.State.Running || c.State.Status != oci.StatusExited || c.State.ExitCode != 137 || c.State.Health != "unhealthy" ||
		!slices.Equal(c.Entrypoint, []string{"httpd"}) || len(c.Ports) != 1 || c.Ports[0].HostPort != 40123 ||
		c.EnvDigests["MODE"] != oci.EnvDigest("one") || len(c.Mounts) != 2 || c.Mounts[1] != (oci.Mount{Type: "volume", Source: "cache", Target: "/cache"}) ||
		c.State.StartedAt.IsZero() {
		t.Fatalf("projection: %+v", c)
	}
	if !c.Matches(oci.ContainerSpec{Image: "busybox:1.36.1", Entrypoint: []string{"httpd"}, Command: []string{"-f", "-p", "8080"}}) {
		t.Fatalf("a Podman container does not match the launch it came from: %+v", c)
	}
	if out, _ := json.Marshal(c); strings.Contains(string(out), "s3cr3t") {
		t.Fatal("the projection carries an environment value")
	}
}

// ---- real Podman ----

// requirePodman skips the test unless Podman answers, or fails it when
// WORKLOAD_TEST_REQUIRE_PODMAN is set. WORKLOAD_TEST_PODMAN_BINARY and
// WORKLOAD_TEST_PODMAN_CONNECTION select the CLI and the system connection.
func requirePodman(t *testing.T) podman.Config {
	t.Helper()
	if testing.Short() {
		t.Skip("short mode")
	}
	cfg := podman.Config{Binary: os.Getenv("WORKLOAD_TEST_PODMAN_BINARY"), Connection: os.Getenv("WORKLOAD_TEST_PODMAN_CONNECTION")}
	if cfg.Binary == "" {
		cfg.Binary = "podman"
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	args := []string{"info", "--format", "{{.Version.Version}}"}
	if cfg.Connection != "" {
		args = append([]string{"--connection", cfg.Connection}, args...)
	}
	if out, err := exec.CommandContext(ctx, cfg.Binary, args...).CombinedOutput(); err != nil {
		if os.Getenv("WORKLOAD_TEST_REQUIRE_PODMAN") != "" {
			t.Fatalf("Podman is required but unavailable: %v: %s", err, strings.TrimSpace(string(out)))
		}
		t.Skipf("Podman is unavailable: %v: %s", err, strings.TrimSpace(string(out)))
	}
	return cfg
}

func conformanceImage() string {
	if i := os.Getenv("WORKLOAD_TEST_OCI_IMAGE"); i != "" {
		return i
	}
	return "docker.io/library/busybox:1.36.1"
}

func TestPodmanConformance(t *testing.T) {
	cfg := requirePodman(t)
	image := conformanceImage()
	ocitest.Run(t, ocitest.Harness{
		New:           func(*testing.T) oci.Engine { return podman.New(cfg) },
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

func TestPodmanSecretReachesOnlyTheContainer(t *testing.T) {
	cfg := requirePodman(t)
	cfg.Secrets = func(context.Context, string) (string, error) { return "value-from-resolver", nil }
	e := podman.New(cfg)
	ctx := t.Context()
	obs, err := e.Observe(ctx, oci.ObserveRequest{})
	if err != nil || !obs.Available {
		t.Fatalf("observe: %+v %v", obs, err)
	}
	if _, err := e.Pull(ctx, oci.PullRequest{Image: conformanceImage()}); err != nil {
		t.Fatal(err)
	}
	spec := oci.ContainerSpec{Name: ocitest.UniqueName(), Image: conformanceImage(), Entrypoint: []string{"sleep"}, Command: []string{"300"},
		Secrets: []oci.SecretRef{{Name: "TOKEN", Ref: "test:token"}}, Labels: ocitest.UniqueLabels(), Network: "none", ReadOnly: true}
	if obs.Has(oci.CapMemoryLimit) {
		spec.Resources.MemoryBytes = 32 << 20
	}
	if obs.Has(oci.CapPIDsLimit) {
		spec.Resources.PIDs = 64 // under gVisor the sandbox's own threads count too
	}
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
	if obs.Has(oci.CapMemoryLimit) {
		stats, err := oci.Stats(ctx, e, oci.StatsRequest{ID: created.ID})
		if err != nil || stats.MemoryLimitBytes == 0 {
			t.Fatalf("stats: %+v %v", stats, err)
		}
	}
	name := ocitest.UniqueName()
	if res, err := oci.EnsureVolume(ctx, e, oci.VolumeRequest{Name: name, Labels: spec.Labels}); err != nil || !res.Created {
		t.Fatalf("ensure volume: %+v %v", res, err)
	}
	if res, err := oci.EnsureVolume(ctx, e, oci.VolumeRequest{Name: name}); err != nil || res.Created {
		t.Fatalf("ensure an existing volume: %+v %v", res, err)
	}
	if res, err := oci.RemoveVolume(ctx, e, oci.VolumeRequest{Name: name}); err != nil || !res.Removed {
		t.Fatalf("remove volume: %+v %v", res, err)
	}
	if res, err := oci.RemoveVolume(ctx, e, oci.VolumeRequest{Name: name}); err != nil || res.Removed {
		t.Fatalf("remove an absent volume: %+v %v", res, err)
	}
}

func TestEventsAreBoundedNormalizedAndLabeled(t *testing.T) {
	since := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	until := since.Add(time.Minute)
	lines := strings.Join([]string{
		// Podman 4: an RFC 3339 time.
		`{"ID":"c1","Image":"busybox","Name":"a","Status":"create","Time":"2026-12-09T10:00:01.5Z","Type":"container","Attributes":{"run":"x","name":"a"}}`,
		`{"ID":"c1","Name":"a","Status":"init","Time":"2026-12-09T10:00:02Z","Type":"container","Attributes":{"run":"x"}}`,
		// Podman 5: Unix seconds and timeNano.
		`{"ID":"c1","Name":"a","Status":"start","Time":1796810403,"timeNano":1796810403000000000,"Type":"container","Attributes":{"run":"x"}}`,
		`{"ID":"c1","Name":"a","Status":"died","Time":"2026-12-09T10:00:04Z","Type":"container","ContainerExitCode":137,"Attributes":{"run":"x"}}`,
		`{"ID":"c2","Name":"b","Status":"start","Time":"2026-12-09T10:00:05Z","Type":"container","Attributes":{"run":"y"}}`,
		`{"ID":"c1","Name":"a","Status":"remove","Time":"2026-12-09T10:00:06Z","Type":"container","Attributes":{"run":"x"}}`,
		`{"ID":"c1","Name":"a","Status":"start","Time":"2026-12-09T10:02:00Z","Type":"container","Attributes":{"run":"x"}}`,
		`{"ID":"img","Status":"pull","Time":"2026-12-09T10:00:07Z","Type":"image"}`,
	}, "\n")
	r := newScripted(infoJSON(true, "v2", []string{"memory"}, "crun"))
	r.answers["events"] = podman.Result{Stdout: []byte(lines)}
	e := podman.New(podman.Config{Runner: r})
	res, err := oci.Events(t.Context(), e, oci.EventsRequest{Labels: map[string]string{"run": "x"}, Since: since, Until: until})
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, ev := range res.Events {
		got = append(got, ev.ID+":"+ev.Action)
	}
	if strings.Join(got, " ") != "c1:create c1:start c1:exit c1:destroy" || res.Truncated {
		t.Fatalf("events: %v %+v", got, res)
	}
	if ex := res.Events[2]; ex.Raw != "died" || ex.ExitCode == nil || *ex.ExitCode != 137 || !ex.Time.Equal(since.Add(4*time.Second)) {
		t.Fatalf("exit event: %+v", ex)
	}
	if !res.Events[1].Time.Equal(since.Add(3 * time.Second)) {
		t.Fatalf("a Podman 5 time: %v", res.Events[1].Time)
	}
	args := strings.Join(r.calls[len(r.calls)-1].Args, " ")
	if !strings.Contains(args, "--since 2026-12-09T10:00:00Z --until 2026-12-09T10:01:00Z --filter type=container --filter label=run=x --format json") {
		t.Fatalf("events arguments: %s", args)
	}
	res, err = oci.Events(t.Context(), e, oci.EventsRequest{Labels: map[string]string{"run": "x"}, Since: since, Until: until, Limit: 2})
	if err != nil || len(res.Events) != 2 || !res.Truncated {
		t.Fatalf("limited events: %+v %v", res, err)
	}
}
