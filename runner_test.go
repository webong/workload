//go:build linux || darwin

package workload

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestVersionParsingAndComparison(t *testing.T) {
	for text, want := range map[string]string{
		"v22.3.0":                             "22.3.0",
		"GNU bash, version 5.2.15(1)-release": "5.2.15",
		"Python 3.12.1":                       "3.12.1",
		"Lua 5.4.6  Copyright (C) 1994-2023":  "5.4.6",
	} {
		numbers, ok := parseVersion(text)
		if !ok || formatVersion(numbers) != want {
			t.Fatalf("parseVersion(%q) = %v, %v; want %s", text, numbers, ok, want)
		}
	}
	for _, c := range []struct {
		version, minimum string
		want             bool
	}{
		{"22.3.0", "22", true}, {"22", "22.0.0", true}, {"21.9.9", "22", false},
		{"8.3.1", "8.1", true}, {"8.0.30", "8.1", false}, {"", "1", false},
	} {
		if got := versionAtLeast(c.version, c.minimum); got != c.want {
			t.Fatalf("versionAtLeast(%q, %q) = %v", c.version, c.minimum, got)
		}
	}
}

// fakeInterpreter writes an executable that prints version when asked and
// appends a line to probes each time it is asked.
func fakeInterpreter(t *testing.T, dir, name, version string) string {
	t.Helper()
	probes := filepath.Join(dir, name+".probes")
	script := "#!/bin/sh\nif [ \"$1\" = --version ]; then echo x >> '" + probes + "'; echo '" + version + "'; exit 0; fi\necho ran \"$@\"\n"
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	return probes
}

func fakeProfiles() []InterpreterProfile {
	return []InterpreterProfile{
		{Name: "bun", Languages: []string{"javascript", "typescript"}, Executables: []string{"fakebun"}, RunArguments: []string{"run"}, EvalArguments: []string{"-e"}, VersionArguments: []string{"--version"}, Image: "oven/bun:1"},
		{Name: "node", Languages: []string{"javascript"}, Executables: []string{"fakenode"}, EvalArguments: []string{"-e"}, VersionArguments: []string{"--version"}, Image: "node:22"},
		{Name: "deno", Languages: []string{"javascript"}, Executables: []string{"fakedeno"}, RunArguments: []string{"run"}, VersionArguments: []string{"--version"}},
		{Name: "qjs", Languages: []string{"javascript"}, Executables: []string{"fakeqjs"}},
		{Name: "php", Languages: []string{"php"}, Executables: []string{"fakephp"}},
	}
}

func newFakeInterpreters(t *testing.T) (*Interpreters, string) {
	t.Helper()
	dir := t.TempDir()
	fakeInterpreter(t, dir, "fakebun", "1.0.5")
	fakeInterpreter(t, dir, "fakenode", "v22.1.0")
	fakeInterpreter(t, dir, "fakedeno", "deno 2.1.0")
	fakeInterpreter(t, dir, "fakeqjs", "")
	r, err := NewInterpreters(InterpretersConfig{Profiles: fakeProfiles(), Finder: PathFinder{Path: dir}})
	if err != nil {
		t.Fatal(err)
	}
	return r, dir
}

func TestFindDirectFollowsPreferenceAndMinimumVersion(t *testing.T) {
	r, dir := newFakeInterpreters(t)
	ctx := context.Background()

	got, err := r.FindDirect(ctx, "javascript", []InterpreterChoice{{Name: "bun"}, {Name: "node"}})
	if err != nil || got.Profile.Name != "bun" || got.Path != filepath.Join(dir, "fakebun") || got.Version != "1.0.5" {
		t.Fatalf("first preference: %+v, %v", got, err)
	}
	got, err = r.FindDirect(ctx, "javascript", []InterpreterChoice{{Name: "bun", MinVersion: "1.1"}, {Name: "node", MinVersion: "22"}})
	if err != nil || got.Profile.Name != "node" || got.Version != "22.1.0" {
		t.Fatalf("minimum version should skip bun: %+v, %v", got, err)
	}
	// deno is installed but not listed, so it is never chosen.
	_, err = r.FindDirect(ctx, "javascript", []InterpreterChoice{{Name: "bun", MinVersion: "2"}, {Name: "node", MinVersion: "23"}})
	var none *NoInterpreterError
	if !errors.As(err, &none) || len(none.Reasons) != 2 || !strings.Contains(none.Reasons[0], "below 2") {
		t.Fatalf("want NoInterpreterError naming both, got %v", err)
	}
	// An interpreter that cannot report its version never meets a minimum.
	_, err = r.FindDirect(ctx, "javascript", []InterpreterChoice{{Name: "qjs", MinVersion: "1"}})
	if !errors.As(err, &none) || !strings.Contains(err.Error(), "version unknown") {
		t.Fatalf("unknown version should not meet a minimum: %v", err)
	}
	_, err = r.FindDirect(ctx, "php", []InterpreterChoice{{Name: "php"}})
	if !errors.As(err, &none) || !strings.Contains(err.Error(), "php is not installed") {
		t.Fatalf("missing interpreter: %v", err)
	}
}

func TestVersionProbeIsCachedPerExecutable(t *testing.T) {
	r, dir := newFakeInterpreters(t)
	for i := 0; i < 3; i++ {
		if _, err := r.FindDirect(context.Background(), "javascript", []InterpreterChoice{{Name: "node", MinVersion: "22"}}); err != nil {
			t.Fatal(err)
		}
	}
	probes, err := os.ReadFile(filepath.Join(dir, "fakenode.probes"))
	if err != nil || strings.Count(string(probes), "x") != 1 {
		t.Fatalf("want one probe, got %q, %v", probes, err)
	}
	// Replacing the executable changes its identity, so it is probed again.
	time.Sleep(10 * time.Millisecond)
	fakeInterpreter(t, dir, "fakenode", "v23.0.0")
	got, err := r.FindDirect(context.Background(), "javascript", []InterpreterChoice{{Name: "node", MinVersion: "23"}})
	if err != nil || got.Version != "23.0.0" {
		t.Fatalf("replaced executable: %+v, %v", got, err)
	}
}

func TestProgramValidation(t *testing.T) {
	r, _ := newFakeInterpreters(t)
	for name, p := range map[string]Program{
		"no language":       {Interpreters: []InterpreterChoice{{Name: "bun"}}, Entry: "a.js"},
		"no interpreters":   {Language: "javascript", Entry: "a.js"},
		"unknown":           {Language: "javascript", Interpreters: []InterpreterChoice{{Name: "spidermonkey"}}, Entry: "a.js"},
		"wrong language":    {Language: "php", Interpreters: []InterpreterChoice{{Name: "bun"}}, Entry: "a.php"},
		"listed twice":      {Language: "javascript", Interpreters: []InterpreterChoice{{Name: "bun"}, {Name: "bun"}}, Entry: "a.js"},
		"bad minimum":       {Language: "javascript", Interpreters: []InterpreterChoice{{Name: "bun", MinVersion: "latest"}}, Entry: "a.js"},
		"entry and source":  {Language: "javascript", Interpreters: []InterpreterChoice{{Name: "bun"}}, Entry: "a.js", Source: "1"},
		"neither":           {Language: "javascript", Interpreters: []InterpreterChoice{{Name: "bun"}}},
		"source no eval":    {Language: "javascript", Interpreters: []InterpreterChoice{{Name: "deno"}}, Source: "1"},
		"relative work dir": {Language: "javascript", Interpreters: []InterpreterChoice{{Name: "bun"}}, Entry: "a.js", WorkingDirectory: "app"},
	} {
		if err := p.validate(r); err == nil {
			t.Fatalf("%s: want validation error", name)
		}
	}
}

func TestRunnerPreparesDirectAndContainerLaunches(t *testing.T) {
	r, dir := newFakeInterpreters(t)
	runner, err := NewRunner("program", r)
	if err != nil {
		t.Fatal(err)
	}
	spec := func(p Program) Spec {
		raw, err := json.Marshal(p)
		if err != nil {
			t.Fatal(err)
		}
		return Spec{AssignmentID: "a", ID: "i", Type: "program", Driver: DriverLocal, DesiredState: DesiredRunning, Revision: 1, Configuration: raw}
	}
	p := Program{Language: "typescript", Interpreters: []InterpreterChoice{{Name: "bun"}}, Entry: "server.ts", Arguments: []string{"--port", "8080"}, WorkingDirectory: dir, Environment: []string{"MODE=test"}}
	ctx := context.Background()
	if err = runner.Validate(ctx, spec(p)); err != nil {
		t.Fatal(err)
	}

	// On the host the entry must exist inside the working directory, and the
	// launch names its resolved path.
	if _, err = runner.Prepare(ctx, spec(p), Placement{Driver: DriverLocal}); err == nil {
		t.Fatal("want an error for a missing entry file")
	}
	if err = os.WriteFile(filepath.Join(dir, "server.ts"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	resolvedDir, err := filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatal(err)
	}
	launch, err := runner.Prepare(ctx, spec(p), Placement{Driver: DriverLocal})
	if err != nil {
		t.Fatal(err)
	}
	want := LaunchSpec{Executable: filepath.Join(dir, "fakebun"), Arguments: []string{"run", filepath.Join(resolvedDir, "server.ts"), "--port", "8080"}, Environment: []string{"MODE=test"}, WorkingDirectory: dir}
	if !reflect.DeepEqual(launch, want) {
		t.Fatalf("direct launch %+v, want %+v", launch, want)
	}

	// In a container the entry is a path inside the image and is not checked.
	containerArguments := []string{"run", "server.ts", "--port", "8080"}
	launch, err = runner.Prepare(ctx, spec(p), Placement{Driver: DriverDocker})
	if err != nil || launch.Image != "oven/bun:1" || launch.Executable != "fakebun" || !reflect.DeepEqual(launch.Arguments, containerArguments) {
		t.Fatalf("container launch %+v, %v", launch, err)
	}

	p.Image = "example/app@sha256:abc"
	launch, err = runner.Prepare(ctx, spec(p), Placement{Driver: DriverKubernetes})
	if err != nil || launch.Image != p.Image || launch.Executable != "fakebun" {
		t.Fatalf("program image launch %+v, %v", launch, err)
	}

	// Inline source uses the interpreter's eval arguments.
	p = Program{Language: "javascript", Interpreters: []InterpreterChoice{{Name: "node"}}, Source: "console.log(1)", WorkingDirectory: dir}
	launch, err = runner.Prepare(ctx, spec(p), Placement{Driver: DriverLocal})
	if err != nil || !reflect.DeepEqual(launch.Arguments, []string{"-e", "console.log(1)"}) {
		t.Fatalf("source launch %+v, %v", launch, err)
	}

	// No listed interpreter has an image.
	p = Program{Language: "javascript", Interpreters: []InterpreterChoice{{Name: "deno"}}, Entry: "a.js"}
	var none *NoInterpreterError
	if _, err = runner.Prepare(ctx, spec(p), Placement{Driver: DriverDocker}); !errors.As(err, &none) {
		t.Fatalf("want NoInterpreterError, got %v", err)
	}
}

func newShellRunner(t *testing.T) *Runner {
	t.Helper()
	r, err := NewInterpreters(InterpretersConfig{Finder: PathFinder{Path: "/bin:/usr/bin"}})
	if err != nil {
		t.Fatal(err)
	}
	runner, err := NewRunner("program", r)
	if err != nil {
		t.Fatal(err)
	}
	return runner
}

func shellProgram(t *testing.T, source string) Program {
	return Program{Language: "shell", Interpreters: []InterpreterChoice{{Name: "sh"}}, Source: source, WorkingDirectory: t.TempDir()}
}

func TestRunReturnsExitCodeAndOutput(t *testing.T) {
	runner := newShellRunner(t)
	result, err := runner.Run(context.Background(), RunSpec{Program: shellProgram(t, "echo out; echo err >&2; exit 3")})
	if err != nil {
		t.Fatal(err)
	}
	if result.ExitCode != 3 || string(result.Stdout) != "out\n" || string(result.Stderr) != "err\n" || result.Truncated {
		t.Fatalf("result %+v", result)
	}
	if result.Interpreter.Profile.Name != "sh" || result.Launch.Executable != "/bin/sh" {
		t.Fatalf("interpreter %+v launch %+v", result.Interpreter, result.Launch)
	}
}

func TestRunPassesStdinArgumentsAndEntryFile(t *testing.T) {
	runner := newShellRunner(t)
	p := shellProgram(t, "cat")
	result, err := runner.Run(context.Background(), RunSpec{Program: p, Stdin: []byte("hello")})
	if err != nil || string(result.Stdout) != "hello" {
		t.Fatalf("stdin: %q, %v", result.Stdout, err)
	}

	p = Program{Language: "shell", Interpreters: []InterpreterChoice{{Name: "sh"}}, Entry: "hook.sh", Arguments: []string{"deploy"}, Environment: []string{"TARGET=staging"}, WorkingDirectory: t.TempDir()}
	if err = os.WriteFile(filepath.Join(p.WorkingDirectory, "hook.sh"), []byte("echo \"$1 to $TARGET\"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	result, err = runner.Run(context.Background(), RunSpec{Program: p})
	if err != nil || string(result.Stdout) != "deploy to staging\n" || result.ExitCode != 0 {
		t.Fatalf("entry file: %+v, %v", result, err)
	}
}

func TestRunBoundsOutput(t *testing.T) {
	runner := newShellRunner(t)
	result, err := runner.Run(context.Background(), RunSpec{Program: shellProgram(t, "printf 0123456789"), MaxOutputBytes: 4})
	if err != nil || string(result.Stdout) != "0123" || !result.Truncated {
		t.Fatalf("result %+v, %v", result, err)
	}
}

func TestRunStopsAtDeadline(t *testing.T) {
	runner := newShellRunner(t)
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	started := time.Now()
	result, err := runner.Run(ctx, RunSpec{Program: shellProgram(t, "echo started; sleep 30"), StopTimeout: time.Second})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("want deadline error, got %v", err)
	}
	if time.Since(started) > 5*time.Second || string(result.Stdout) != "started\n" {
		t.Fatalf("result %+v after %s", result, time.Since(started))
	}
}

func TestRunKillsAProgramThatIgnoresTerm(t *testing.T) {
	runner := newShellRunner(t)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	started := time.Now()
	result, err := runner.Run(ctx, RunSpec{Program: shellProgram(t, "trap '' TERM; while :; do sleep 0.05; done"), StopTimeout: 200 * time.Millisecond})
	if !errors.Is(err, context.DeadlineExceeded) || result.ExitCode != -1 {
		t.Fatalf("want killed run, got %+v, %v", result, err)
	}
	if time.Since(started) > 5*time.Second {
		t.Fatalf("kill took %s", time.Since(started))
	}
}

func TestRunRemovesWhatTheProgramLeftBehind(t *testing.T) {
	runner := newShellRunner(t)
	result, err := runner.Run(context.Background(), RunSpec{Program: shellProgram(t, "sleep 30 > /dev/null 2>&1 & echo $!"), StopTimeout: time.Second})
	if err != nil || result.ExitCode != 0 {
		t.Fatalf("result %+v, %v", result, err)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(result.Stdout)))
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for !errors.Is(syscall.Kill(pid, 0), syscall.ESRCH) {
		if time.Now().After(deadline) {
			t.Fatalf("background process %d survived the run", pid)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestRunRefusesWhatItCannotDo(t *testing.T) {
	runner := newShellRunner(t)
	ctx := context.Background()
	withLimits := shellProgram(t, "true")
	withLimits.Limits = ResourceLimits{MemoryBytes: 1 << 20}
	withEndpoints := shellProgram(t, "true")
	withEndpoints.Endpoints = []EndpointSpec{{Name: "http", Port: 8080}}
	withImage := shellProgram(t, "true")
	withImage.Image = "bash:5"
	noWorkDir := shellProgram(t, "true")
	noWorkDir.WorkingDirectory = ""
	for name, p := range map[string]Program{"limits": withLimits, "endpoints": withEndpoints, "image": withImage, "working directory": noWorkDir} {
		if _, err := runner.Run(ctx, RunSpec{Program: p}); err == nil {
			t.Fatalf("%s: want error", name)
		}
	}
	missing := Program{Language: "php", Interpreters: []InterpreterChoice{{Name: "php", MinVersion: "999"}}, Source: "echo 1;", WorkingDirectory: t.TempDir()}
	var none *NoInterpreterError
	if _, err := runner.Run(ctx, RunSpec{Program: missing}); !errors.As(err, &none) {
		t.Fatalf("want NoInterpreterError, got %v", err)
	}
}

func TestRunDoesNotLeakTheHostEnvironment(t *testing.T) {
	t.Setenv("WORKLOAD_HOST_SECRET", "leaked")
	runner := newShellRunner(t)
	p := shellProgram(t, "env")
	p.Environment = []string{"MODE=test"}
	result, err := runner.Run(context.Background(), RunSpec{Program: p})
	if err != nil {
		t.Fatal(err)
	}
	env := strings.Fields(string(result.Stdout))
	if strings.Contains(string(result.Stdout), "WORKLOAD_HOST_SECRET") || !containsString(env, "MODE=test") || !containsString(env, "PATH=/usr/bin:/bin") {
		t.Fatalf("environment %q", result.Stdout)
	}

	// Opting in adds the host environment; the program's entries still win.
	p.Environment = []string{"MODE=test", "WORKLOAD_HOST_SECRET=overridden"}
	result, err = runner.Run(context.Background(), RunSpec{Program: p, InheritEnvironment: true})
	if err != nil {
		t.Fatal(err)
	}
	env = strings.Fields(string(result.Stdout))
	if !containsString(env, "WORKLOAD_HOST_SECRET=overridden") || !containsString(env, "MODE=test") || !containsString(env, "PATH="+os.Getenv("PATH")) {
		t.Fatalf("inherited environment %q", result.Stdout)
	}
}

func TestRunPathStartsWithTheInterpreterDirectory(t *testing.T) {
	if got := runEnvironment(false, "/opt/homebrew/bin/node", nil); !reflect.DeepEqual(got, []string{"PATH=/opt/homebrew/bin:/usr/bin:/bin"}) {
		t.Fatalf("environment %q", got)
	}
	if got := runEnvironment(false, "/usr/bin/python3", []string{"PATH=/custom"}); !reflect.DeepEqual(got, []string{"PATH=/usr/bin:/bin", "PATH=/custom"}) {
		t.Fatalf("environment %q", got)
	}
}

func TestRunKeepsEntryInsideWorkingDirectory(t *testing.T) {
	runner := newShellRunner(t)
	outside := t.TempDir()
	if err := os.WriteFile(filepath.Join(outside, "evil.sh"), []byte("echo escaped\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	work := t.TempDir()
	for name, content := range map[string]string{"ok.sh": "echo ok\n", ".hidden.sh": "echo hidden\n", "lib/inner.sh": "echo inner\n"} {
		path := filepath.Join(work, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink(filepath.Join(outside, "evil.sh"), filepath.Join(work, "escape.sh")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(work, "outdir")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("lib/inner.sh", filepath.Join(work, "link.sh")); err != nil {
		t.Fatal(err)
	}
	program := func(entry string) Program {
		return Program{Language: "shell", Interpreters: []InterpreterChoice{{Name: "sh"}}, Entry: entry, WorkingDirectory: work}
	}
	for _, entry := range []string{
		"../" + filepath.Base(outside) + "/evil.sh", "lib/../../evil.sh", filepath.Join(outside, "evil.sh"),
		".hidden.sh", "lib/.hidden.sh", `lib\inner.sh`, "./ok.sh", "escape.sh", "outdir/evil.sh", "lib", "missing.sh",
	} {
		result, err := runner.Run(context.Background(), RunSpec{Program: program(entry)})
		if err == nil {
			t.Fatalf("entry %q: want error, ran with %q", entry, result.Stdout)
		}
	}
	for entry, want := range map[string]string{"ok.sh": "ok\n", "lib/inner.sh": "inner\n", "link.sh": "inner\n"} {
		result, err := runner.Run(context.Background(), RunSpec{Program: program(entry)})
		if err != nil || string(result.Stdout) != want {
			t.Fatalf("entry %q: %+v, %v", entry, result, err)
		}
	}

	// The local driver refuses an escaping entry when it validates and prepares.
	raw, err := json.Marshal(program("../evil.sh"))
	if err != nil {
		t.Fatal(err)
	}
	s := Spec{AssignmentID: "a", ID: "i", Type: "program", Driver: DriverLocal, DesiredState: DesiredRunning, Revision: 1, Configuration: raw}
	if err = runner.Validate(context.Background(), s); err == nil {
		t.Fatal("Validate: want error for an escaping entry")
	}
	raw, _ = json.Marshal(program("escape.sh"))
	s.Configuration = raw
	if _, err = runner.Prepare(context.Background(), s, Placement{Driver: DriverLocal}); err == nil {
		t.Fatal("Prepare: want error for a symlink leading outside")
	}
	container := program("../evil.sh")
	container.Image = "example/hooks@sha256:abc"
	raw, _ = json.Marshal(container)
	s.Configuration, s.Driver = raw, DriverDocker
	if err = runner.Validate(context.Background(), s); err != nil {
		t.Fatalf("container Validate keeps the entry: %v", err)
	}
	if _, err = runner.Prepare(context.Background(), s, Placement{Driver: DriverDocker}); err != nil {
		t.Fatalf("container launches keep their entry: %v", err)
	}
}

func containsString(values []string, want string) bool {
	for _, v := range values {
		if v == want {
			return true
		}
	}
	return false
}
