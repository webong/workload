package applecontainer_test

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/webong/workload/oci"
	"github.com/webong/workload/oci/applecontainer"
	"github.com/webong/workload/oci/ocitest"
)

// scripted answers CLI calls by their first arguments and records them.
type scripted struct {
	mu      sync.Mutex
	calls   []applecontainer.Command
	answers map[string]applecontainer.Result
}

func (s *scripted) Run(ctx context.Context, c applecontainer.Command) (applecontainer.Result, error) {
	if err := ctx.Err(); err != nil {
		return applecontainer.Result{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, c)
	for n := len(c.Args); n > 0; n-- {
		if res, ok := s.answers[strings.Join(c.Args[:n], " ")]; ok {
			return res, nil
		}
	}
	return applecontainer.Result{ExitCode: 1, Stderr: []byte("Error: unexpected call: " + strings.Join(c.Args, " "))}, nil
}

const runningStatus = `{"apiServerAppName":"container-apiserver","apiServerBuild":"release","apiServerCommit":"6e65319","apiServerVersion":"container-apiserver version 1.2.0 (build: release, commit: 6e65319)","appRoot":"/Users/me/Library/Application Support/com.apple.container/","installRoot":"/usr/local/","logRoot":null,"status":"running"}`

func newScripted() *scripted {
	return &scripted{answers: map[string]applecontainer.Result{"system status": {Stdout: []byte(runningStatus)}}}
}

func fixture(t *testing.T) []byte {
	t.Helper()
	b, err := os.ReadFile("testdata/inspect.json")
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestObservationDeclaresOnlyWhatTheToolProvides(t *testing.T) {
	obs, err := applecontainer.New(applecontainer.Config{Runner: newScripted()}).Observe(t.Context(), oci.ObserveRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if !obs.Available || obs.Engine != "apple-container" || obs.EngineVersion != "1.2.0" || obs.Boundary != "kernel" || obs.OS != "linux" {
		t.Fatalf("observation: %+v", obs)
	}
	if !obs.Has(oci.CapContainer, oci.CapMemoryLimit, oci.CapCPULimit, oci.CapPortPublish, oci.CapMountBind, oci.CapSecretEnv) {
		t.Fatalf("capabilities: %v", obs.Capabilities)
	}
	for _, c := range []oci.Capability{oci.CapNetwork, oci.CapVolume, oci.CapStats, oci.CapEvents, oci.CapNetworkNone, oci.CapNetworkNamed,
		oci.CapMountVolume, oci.CapDevices, oci.CapPIDsLimit, oci.CapNoNewPrivileges} {
		if obs.Has(c) {
			t.Errorf("declares %s", c)
		}
	}
	if !obs.Enforcement["resources.memoryBytes"].Enforced || obs.Enforcement["resources.pids"].Enforced || obs.Enforcement["network.none"].Enforced {
		t.Fatalf("enforcement: %+v", obs.Enforcement)
	}
}

func TestStoppedServicesAreAnObservationNotAnError(t *testing.T) {
	for name, res := range map[string]applecontainer.Result{
		"unregistered": {ExitCode: 1, Stdout: []byte(`{"appRoot":"","installRoot":"","status":"unregistered"}`)},
		"plugins":      {ExitCode: 1, Stderr: []byte("Error: Plugins are unavailable. Start the container system services and retry:\n\n    container system start")},
	} {
		r := &scripted{answers: map[string]applecontainer.Result{"system status": res}}
		e := applecontainer.New(applecontainer.Config{Runner: r})
		obs, err := e.Observe(t.Context(), oci.ObserveRequest{})
		if err != nil || obs.Available || obs.Error == "" {
			t.Fatalf("%s: observation %+v err %v", name, obs, err)
		}
		_, err = e.Create(t.Context(), oci.CreateRequest{Spec: oci.ContainerSpec{Name: "app", Image: "app:1"}})
		if oci.CodeOf(err) != oci.CodeUnavailable {
			t.Fatalf("%s: create with stopped services: %v", name, err)
		}
	}
}

func TestCreateArguments(t *testing.T) {
	r := newScripted()
	r.answers["create"] = applecontainer.Result{Stdout: []byte("app\n")}
	e := applecontainer.New(applecontainer.Config{Runner: r, FreePort: func(protocol, hostIP string) (int, error) {
		if protocol != "tcp" || hostIP != "127.0.0.1" {
			t.Fatalf("free port for %s %s", protocol, hostIP)
		}
		return 40123, nil
	}, Secrets: func(context.Context, string) (string, error) { return "s3cr3t", nil }})
	spec := oci.ContainerSpec{
		Name: "app", Image: "ghcr.io/o/app:1", Entrypoint: []string{"/app", "--flag"}, Command: []string{"serve"},
		Environment: []oci.EnvVar{{Name: "MODE", Value: "one"}}, Secrets: []oci.SecretRef{{Name: "TOKEN", Ref: "vault:token"}},
		Ports:     []oci.Port{{ContainerPort: 8080, HostIP: "127.0.0.1"}, {ContainerPort: 53, Protocol: "udp", HostIP: "::1", HostPort: 5353}},
		Mounts:    []oci.Mount{{Type: oci.MountBind, Source: "/srv/data", Target: "/data", ReadOnly: true}, {Type: oci.MountTmpfs, Target: "/tmp"}},
		Resources: oci.Resources{MemoryBytes: 256 << 20, MilliCPU: 2000}, ReadOnly: true, User: "1000:1000", WorkingDir: "/srv",
		Labels: map[string]string{"b.example/x": "2", "a.example/y": "1"},
	}
	res, err := e.Create(t.Context(), oci.CreateRequest{Spec: spec})
	if err != nil || res.ID != "app" {
		t.Fatalf("create: %+v %v", res, err)
	}
	create := r.calls[len(r.calls)-1]
	joined := strings.Join(create.Args, " ")
	if strings.Contains(joined, "s3cr3t") || !slices.Contains(create.Env, "TOKEN=s3cr3t") {
		t.Fatalf("secret placement: args=%q env=%q", joined, create.Env)
	}
	for _, want := range []string{
		"create --name app", "--label a.example/y=1 --label b.example/x=2", "--env MODE=one --env TOKEN",
		"--publish 127.0.0.1:40123:8080", "--publish [::1]:5353:53/udp", "--mount type=bind,source=/srv/data,target=/data,readonly",
		"--tmpfs /tmp", "--memory 256M", "--cpus 2", "--read-only", "--workdir /srv", "--user 1000:1000",
		"--entrypoint /app -- ghcr.io/o/app:1 --flag serve",
	} {
		if !strings.Contains(joined, want) {
			t.Errorf("create arguments lack %q:\n%s", want, joined)
		}
	}
	if strings.Contains(joined, "no-new-privileges") {
		t.Errorf("an option the tool lacks was passed: %s", joined)
	}
}

func TestWhatTheToolCannotExpressIsRefusedBeforeCreating(t *testing.T) {
	for name, tc := range map[string]struct {
		spec oci.ContainerSpec
		code oci.Code
	}{
		"fractional CPU":       {oci.ContainerSpec{Resources: oci.Resources{MilliCPU: 500}}, oci.CodeUnsupported},
		"memory below MiB":     {oci.ContainerSpec{Resources: oci.Resources{MemoryBytes: 256<<20 + 1}}, oci.CodeUnsupported},
		"memory below 200 MiB": {oci.ContainerSpec{Resources: oci.Resources{MemoryBytes: 128 << 20}}, oci.CodeUnsupported},
		"comma in a mount":     {oci.ContainerSpec{Mounts: []oci.Mount{{Type: oci.MountBind, Source: "/a,b", Target: "/d"}}}, oci.CodeUnsupported},
		"PID limit":            {oci.ContainerSpec{Resources: oci.Resources{PIDs: 10}}, oci.CodeUnsupported},
		"no network":           {oci.ContainerSpec{Network: "none"}, oci.CodeUnsupported},
		"named volume":         {oci.ContainerSpec{Mounts: []oci.Mount{{Type: oci.MountVolume, Source: "cache", Target: "/c"}}}, oci.CodeUnsupported},
		"name over 63":         {oci.ContainerSpec{Name: strings.Repeat("a", 64)}, oci.CodeInvalid},
		"one-character name":   {oci.ContainerSpec{Name: "a"}, oci.CodeInvalid},
	} {
		r := newScripted()
		spec := tc.spec
		if spec.Name == "" {
			spec.Name = "app"
		}
		spec.Image = "busybox:1"
		_, err := applecontainer.New(applecontainer.Config{Runner: r}).Create(t.Context(), oci.CreateRequest{Spec: spec})
		if oci.CodeOf(err) != tc.code {
			t.Errorf("%s: %v, want %s", name, err, tc.code)
		}
		for _, c := range r.calls {
			if c.Args[0] == "create" {
				t.Errorf("%s: create ran", name)
			}
		}
	}
}

func TestInspectProjection(t *testing.T) {
	r := &scripted{answers: map[string]applecontainer.Result{"inspect app": {Stdout: fixture(t)}}}
	res, err := applecontainer.New(applecontainer.Config{Runner: r}).Inspect(t.Context(), oci.InspectRequest{ID: "app"})
	if err != nil {
		t.Fatal(err)
	}
	c := res.Container
	if c.ID != "app" || c.Name != "app" || c.Image != "docker.io/library/busybox:1.36.1" || !c.State.Running || c.State.Status != oci.StatusRunning ||
		c.State.StartedAt.IsZero() || c.Resources != (oci.Resources{MemoryBytes: 256 << 20, MilliCPU: 2000}) || !c.ReadOnly ||
		c.User != "1000:1000" || c.WorkingDir != "/srv" || c.EnvDigests["MODE"] != oci.EnvDigest("one") ||
		len(c.Ports) != 1 || c.Ports[0] != (oci.Port{ContainerPort: 8080, Protocol: "tcp", HostIP: "127.0.0.1", HostPort: 40123}) {
		t.Fatalf("projection: %+v", c)
	}
	wantMounts := []oci.Mount{{Type: oci.MountBind, Source: "/Users/me/data", Target: "/data", ReadOnly: true},
		{Type: oci.MountTmpfs, Target: "/scratch"}, {Type: oci.MountVolume, Source: "cache", Target: "/cache"}}
	if !slices.Equal(c.Mounts, wantMounts) {
		t.Fatalf("mounts: %+v", c.Mounts)
	}
	launch := oci.ContainerSpec{Image: "busybox:1.36.1", Entrypoint: []string{"httpd"}, Command: []string{"-f", "-p", "8080"},
		Environment: []oci.EnvVar{{Name: "MODE", Value: "one"}}, ReadOnly: true, User: "1000:1000", WorkingDir: "/srv",
		Resources: oci.Resources{MemoryBytes: 256 << 20, MilliCPU: 2000}}
	if !c.Matches(launch) {
		t.Fatalf("the container does not match the launch it came from: %+v", c)
	}
	if out, _ := json.Marshal(c); strings.Contains(string(out), "s3cr3t") {
		t.Fatal("the projection carries an environment value")
	}
}

func TestListFiltersHere(t *testing.T) {
	r := &scripted{answers: map[string]applecontainer.Result{"list --all --format json": {Stdout: fixture(t)}}}
	e := applecontainer.New(applecontainer.Config{Runner: r})
	for _, tc := range []struct {
		req  oci.ListRequest
		want int
	}{
		{oci.ListRequest{Name: "app"}, 1},
		{oci.ListRequest{Name: "ap"}, 0},
		{oci.ListRequest{Labels: map[string]string{"workload.provisioning.instance": "a1"}}, 1},
		{oci.ListRequest{Labels: map[string]string{"workload.provisioning.instance": "a2"}}, 0},
	} {
		res, err := e.List(t.Context(), tc.req)
		if err != nil || len(res.Containers) != tc.want {
			t.Errorf("%+v: %+v %v", tc.req, res, err)
		}
	}
}

func TestRemoveRefusesARunningContainerWithoutForce(t *testing.T) {
	r := &scripted{answers: map[string]applecontainer.Result{"inspect app": {Stdout: fixture(t)}, "delete": {}}}
	e := applecontainer.New(applecontainer.Config{Runner: r})
	if _, err := e.Remove(t.Context(), oci.RemoveRequest{ID: "app"}); oci.CodeOf(err) != oci.CodeConflict {
		t.Fatalf("remove without force: %v", err)
	}
	if res, err := e.Remove(t.Context(), oci.RemoveRequest{ID: "app", Force: true}); err != nil || res.AlreadyAbsent {
		t.Fatalf("remove with force: %+v %v", res, err)
	}
	r.answers["inspect gone"] = applecontainer.Result{ExitCode: 1, Stderr: []byte("Error: notFound: \"container not found: gone\"")}
	r.answers["delete --force gone"] = applecontainer.Result{ExitCode: 1, Stderr: []byte("Error: notFound: \"container not found: gone\"")}
	for _, force := range []bool{false, true} {
		if res, err := e.Remove(t.Context(), oci.RemoveRequest{ID: "gone", Force: force}); err != nil || !res.AlreadyAbsent {
			t.Fatalf("remove a missing container (force %v): %+v %v", force, res, err)
		}
	}
}

func TestStopIsConfirmedOnlyByInspection(t *testing.T) {
	r := &scripted{answers: map[string]applecontainer.Result{"stop": {}, "inspect app": {Stdout: fixture(t)}}}
	res, err := applecontainer.New(applecontainer.Config{Runner: r}).Stop(t.Context(), oci.StopRequest{ID: "app"})
	if err != nil || res.Stopped {
		t.Fatalf("a container still running was reported stopped: %+v %v", res, err)
	}
	stopped := strings.Replace(string(fixture(t)), `"state" : "running"`, `"state" : "stopped"`, 1)
	r.answers["inspect app"] = applecontainer.Result{Stdout: []byte(stopped)}
	r.answers["stop"] = applecontainer.Result{ExitCode: 1, Stderr: []byte("Error: container app is not running")}
	res, err = applecontainer.New(applecontainer.Config{Runner: r}).Stop(t.Context(), oci.StopRequest{ID: "app"})
	if err != nil || !res.Stopped || res.Absent {
		t.Fatalf("stopping a stopped container: %+v %v", res, err)
	}
}

// Without a kernel the services run but nothing can start: the engine is unavailable,
// not failing one launch.
func TestMissingKernelIsUnavailable(t *testing.T) {
	r := newScripted()
	r.answers["create"] = applecontainer.Result{ExitCode: 1, Stderr: []byte("Error: default kernel not configured for architecture arm64, please use the `container system kernel set` command to configure it")}
	_, err := applecontainer.New(applecontainer.Config{Runner: r}).Create(t.Context(), oci.CreateRequest{Spec: oci.ContainerSpec{Name: "app", Image: "busybox:1"}})
	if oci.CodeOf(err) != oci.CodeUnavailable {
		t.Fatalf("create without a kernel: %v", err)
	}
}

func TestPullUnpacksOnlyOnePlatform(t *testing.T) {
	r := &scripted{answers: map[string]applecontainer.Result{
		"image pull":    {},
		"image inspect": {Stdout: []byte(`[{"id":"73aa","configuration":{"name":"docker.io/library/busybox:1.36.1"}}]`)},
	}}
	e := applecontainer.New(applecontainer.Config{Runner: r})
	res, err := e.Pull(t.Context(), oci.PullRequest{Image: "busybox:1.36.1"})
	if err != nil || res.ID != "73aa" {
		t.Fatalf("pull: %+v %v", res, err)
	}
	if got := strings.Join(r.calls[0].Args, " "); got != "image pull --progress none --platform linux/"+runtime.GOARCH+" busybox:1.36.1" {
		t.Fatalf("pull arguments: %s", got)
	}
	if _, err := e.Pull(t.Context(), oci.PullRequest{Image: "busybox:1.36.1", Platform: "linux/amd64"}); err != nil ||
		!strings.Contains(strings.Join(r.calls[2].Args, " "), "--platform linux/amd64") {
		t.Fatalf("an explicit platform was not kept: %v %v", r.calls[2].Args, err)
	}
}

func TestLogsCannotSelectByTime(t *testing.T) {
	r := &scripted{answers: map[string]applecontainer.Result{"logs -n 5 app": {Stdout: []byte("one\ntwo\n")}}}
	e := applecontainer.New(applecontainer.Config{Runner: r})
	if res, err := e.Logs(t.Context(), oci.LogsRequest{ID: "app", Tail: 5}); err != nil || string(res.Data) != "one\ntwo\n" {
		t.Fatalf("logs: %+v %v", res, err)
	}
	if _, err := e.Logs(t.Context(), oci.LogsRequest{ID: "app", Since: time.Now()}); oci.CodeOf(err) != oci.CodeUnsupported {
		t.Fatalf("logs since: %v", err)
	}
}

// ---- real Apple Container ----

// requireAppleContainer skips the test unless the container system services answer.
// WORKLOAD_TEST_APPLE_CONTAINER_BINARY selects the CLI.
func requireAppleContainer(t *testing.T) applecontainer.Config {
	t.Helper()
	if testing.Short() {
		t.Skip("short mode")
	}
	cfg := applecontainer.Config{Binary: os.Getenv("WORKLOAD_TEST_APPLE_CONTAINER_BINARY")}
	if cfg.Binary == "" {
		cfg.Binary = "container"
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	if out, err := exec.CommandContext(ctx, cfg.Binary, "system", "status").CombinedOutput(); err != nil {
		t.Skipf("Apple Container is unavailable: %v: %s", err, strings.TrimSpace(string(out)))
	}
	return cfg
}

func conformanceImage() string {
	if i := os.Getenv("WORKLOAD_TEST_OCI_IMAGE"); i != "" {
		return i
	}
	return "docker.io/library/busybox:1.36.1"
}

func TestAppleContainerConformance(t *testing.T) {
	cfg := requireAppleContainer(t)
	image := conformanceImage()
	ocitest.Run(t, ocitest.Harness{
		New:           func(*testing.T) oci.Engine { return applecontainer.New(cfg) },
		Image:         image,
		Pull:          image,
		Entrypoint:    []string{"httpd"},
		Command:       []string{"-f", "-p", "8080"},
		ContainerPort: 8080,
		ExecCommand:   []string{"echo", "hello"},
		ExecOutput:    "hello\n",
		Shell:         true,
		Timeout:       5 * time.Minute,
	})
}

func TestAppleContainerSecretReachesOnlyTheContainer(t *testing.T) {
	cfg := requireAppleContainer(t)
	cfg.Secrets = func(context.Context, string) (string, error) { return "value-from-resolver", nil }
	e := applecontainer.New(cfg)
	ctx := t.Context()
	if _, err := e.Pull(ctx, oci.PullRequest{Image: conformanceImage()}); err != nil {
		t.Fatal(err)
	}
	spec := oci.ContainerSpec{Name: ocitest.UniqueName(), Image: conformanceImage(), Entrypoint: []string{"sleep"}, Command: []string{"300"},
		Secrets: []oci.SecretRef{{Name: "TOKEN", Ref: "test:token"}}, Labels: ocitest.UniqueLabels(), ReadOnly: true,
		Resources: oci.Resources{MemoryBytes: 256 << 20, MilliCPU: 1000}}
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
}
