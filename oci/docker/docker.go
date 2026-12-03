// Package docker is the oci engine for a Docker daemon, driven through the docker CLI so
// that workload keeps to the standard library. Docker's conventions (argument syntax,
// inspect fields, error texts, runtimes) stay in this package; shared code sees only the
// oci contract and this engine's declared capabilities.
package docker

import (
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"os/exec"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/webong/workload/oci"
)

// SecretResolver returns the value of a secret reference. It is called only during Create,
// and the value reaches the container through the CLI process environment, never through
// its arguments.
type SecretResolver func(ctx context.Context, ref string) (string, error)

// Config configures the engine.
type Config struct {
	// Binary is the docker CLI; default "docker".
	Binary string
	// Context selects a Docker context on every invocation, without changing global state.
	Context string
	Runner  Runner
	Secrets SecretResolver
	Now     func() time.Time
}

// Engine is the Docker engine.
type Engine struct {
	cfg Config

	mu       sync.Mutex
	observed oci.Observation
	expires  time.Time
}

// observationTTL bounds how long Create relies on an earlier observation of the daemon.
const observationTTL = time.Minute

var (
	_ oci.Engine        = (*Engine)(nil)
	_ oci.NetworkEngine = (*Engine)(nil)
	_ oci.VolumeEngine  = (*Engine)(nil)
	_ oci.StatsEngine   = (*Engine)(nil)
)

// New returns a Docker engine.
func New(cfg Config) *Engine {
	if cfg.Binary == "" {
		cfg.Binary = "docker"
	}
	if cfg.Runner == nil {
		cfg.Runner = ExecRunner{}
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &Engine{cfg: cfg}
}

// current returns a recent available observation, observing again when it is stale.
func (e *Engine) current(ctx context.Context) (oci.Observation, error) {
	e.mu.Lock()
	if e.observed.Available && e.cfg.Now().Before(e.expires) {
		obs := e.observed
		e.mu.Unlock()
		return obs, nil
	}
	e.mu.Unlock()
	obs, err := e.Observe(ctx, oci.ObserveRequest{})
	if err != nil {
		return obs, err
	}
	if obs.Available {
		e.mu.Lock()
		e.observed, e.expires = obs, e.cfg.Now().Add(observationTTL)
		e.mu.Unlock()
	}
	return obs, nil
}

// run invokes the CLI and classifies failures. A non-zero exit becomes an *oci.Error.
func (e *Engine) run(ctx context.Context, op oci.Operation, c Command) (Result, error) {
	if err := ctx.Err(); err != nil {
		return Result{}, oci.Canceled(op, err)
	}
	c.Binary = e.cfg.Binary
	if e.cfg.Context != "" {
		c.Args = append([]string{"--context", e.cfg.Context}, c.Args...)
	}
	res, err := e.cfg.Runner.Run(ctx, c)
	if ctxErr := ctx.Err(); ctxErr != nil {
		return res, oci.Canceled(op, ctxErr)
	}
	if err != nil {
		if errors.Is(err, exec.ErrNotFound) {
			return res, &oci.Error{Code: oci.CodeUnavailable, Op: op, Msg: "docker CLI is not installed"}
		}
		return res, &oci.Error{Code: oci.CodeUnavailable, Op: op, Err: err}
	}
	if res.ExitCode != 0 {
		return res, classify(op, res)
	}
	return res, nil
}

func classify(op oci.Operation, res Result) *oci.Error {
	text := strings.TrimSpace(string(res.Stderr))
	if text == "" {
		text = strings.TrimSpace(string(res.Stdout))
	}
	lower := strings.ToLower(text)
	msg := firstLine(text)
	code := oci.CodeFailed
	switch {
	case strings.Contains(lower, "cannot connect to the docker daemon"), strings.Contains(lower, "error during connect"),
		strings.Contains(lower, "connection refused"), strings.Contains(lower, "is the docker daemon running"):
		code = oci.CodeUnavailable
	case strings.Contains(lower, "no such container"), strings.Contains(lower, "no such object"),
		strings.Contains(lower, "no such image"), strings.Contains(lower, "no such volume"),
		strings.Contains(lower, "network") && strings.Contains(lower, "not found"),
		strings.Contains(lower, "manifest unknown"), strings.Contains(lower, "pull access denied"),
		strings.Contains(lower, "repository does not exist"):
		code = oci.CodeNotFound
	case strings.Contains(lower, "is already in use"), strings.Contains(lower, "conflict"),
		strings.Contains(lower, "cannot remove a running container"), strings.Contains(lower, "stop the container before removing"),
		strings.Contains(lower, "is not running"):
		code = oci.CodeConflict
	case strings.Contains(lower, "permission denied") && strings.Contains(lower, "docker.sock"):
		code = oci.CodeUnavailable
	}
	return &oci.Error{Code: code, Op: op, Msg: msg}
}

func firstLine(s string) string {
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		s = s[:i]
	}
	if len(s) > 300 {
		s = s[:300]
	}
	return s
}

// ---- observe ----

type versionInfo struct {
	Server struct {
		Version    string `json:"Version"`
		APIVersion string `json:"ApiVersion"`
		Os         string `json:"Os"`
		Arch       string `json:"Arch"`
	} `json:"Server"`
}

type systemInfo struct {
	OSType          string   `json:"OSType"`
	Architecture    string   `json:"Architecture"`
	MemoryLimit     bool     `json:"MemoryLimit"`
	CPUCfsQuota     bool     `json:"CpuCfsQuota"`
	PidsLimit       bool     `json:"PidsLimit"`
	SecurityOptions []string `json:"SecurityOptions"`
	DefaultRuntime  string   `json:"DefaultRuntime"`
}

// kernelRuntimes serve container syscalls from a separate kernel.
var kernelRuntimes = []string{"runsc", "kata", "kata-runtime", "kata-qemu", "kata-fc", "io.containerd.kata.v2", "io.containerd.runsc.v1"}

// Observe implements oci.Engine.
func (e *Engine) Observe(ctx context.Context, r oci.ObserveRequest) (oci.Observation, error) {
	if err := r.Validate(); err != nil {
		return oci.Observation{}, err
	}
	obs := oci.Observation{Version: oci.Version, Engine: "docker", Capabilities: []oci.Capability{}, ObservedAt: e.cfg.Now().UTC()}
	out, err := e.run(ctx, oci.OpObserve, Command{Args: []string{"version", "--format", "{{json .}}"}})
	if err != nil {
		if oci.CodeOf(err) == oci.CodeCanceled {
			return oci.Observation{}, err
		}
		obs.Error = err.Error()
		return obs, nil
	}
	var v versionInfo
	if json.Unmarshal(lastJSON(out.Stdout), &v) != nil || v.Server.Version == "" {
		obs.Error = "docker server version is unavailable"
		return obs, nil
	}
	out, err = e.run(ctx, oci.OpObserve, Command{Args: []string{"info", "--format", "{{json .}}"}})
	if err != nil {
		if oci.CodeOf(err) == oci.CodeCanceled {
			return oci.Observation{}, err
		}
		obs.Error = err.Error()
		return obs, nil
	}
	var info systemInfo
	if err := json.Unmarshal(lastJSON(out.Stdout), &info); err != nil {
		obs.Error = "docker info was invalid"
		return obs, nil
	}
	return describe(obs, v, info), nil
}

func describe(obs oci.Observation, v versionInfo, info systemInfo) oci.Observation {
	obs.Available = true
	obs.EngineVersion = v.Server.Version
	obs.OS = strings.ToLower(firstNonEmpty(info.OSType, v.Server.Os))
	obs.Arch = normalizeArch(firstNonEmpty(info.Architecture, v.Server.Arch))
	for _, opt := range info.SecurityOptions {
		if strings.Contains(opt, "rootless") {
			obs.Rootless = true
		}
	}
	obs.Boundary = "container"
	if slices.Contains(kernelRuntimes, info.DefaultRuntime) {
		obs.Boundary = "kernel"
	}
	obs.Capabilities = []oci.Capability{
		oci.CapImagePull, oci.CapImageBuild, oci.CapContainer, oci.CapLogs, oci.CapExec, oci.CapPortPublish,
		oci.CapMountBind, oci.CapMountVolume, oci.CapMountTmpfs, oci.CapDevices, oci.CapNetworkNone, oci.CapNetworkNamed,
		oci.CapReadOnlyRootFS, oci.CapNoNewPrivileges, oci.CapSecretEnv, oci.CapNetwork, oci.CapVolume, oci.CapStats,
	}
	limitReason := "unsupported"
	if obs.Rootless {
		limitReason = "permission" // cgroup controllers are not delegated to this user
	}
	enforced := oci.Enforcement{Enforced: true}
	missing := func(reason string) oci.Enforcement { return oci.Enforcement{Reason: reason} }
	obs.Enforcement = map[string]oci.Enforcement{
		"filesystem":          enforced, // only the image and the declared mounts are visible
		"environment":         enforced, // only declared entries and the image's own defaults
		"devices":             enforced, // only declared devices
		"network.none":        enforced,
		"network.open":        enforced,
		"network.ports":       missing("unsupported"),
		"network.proxy":       missing("unsupported"),
		"process":             missing("unsupported"), // child processes cannot be denied
		"resources.cpuTimeMs": missing("unsupported"), "resources.wallTimeMs": missing("unsupported"),
		"resources.openFiles": missing("unsupported"), "resources.writeBytes": missing("unsupported"),
		"lifecycle.fresh":               enforced, // a new container has a new writable layer
		"lifecycle.workspace":           enforced, // a named volume
		"lifecycle.snapshot.filesystem": missing("unsupported"), "lifecycle.snapshot.memory": missing("unsupported"),
	}
	set := func(ok bool, class string, c oci.Capability) {
		if ok {
			obs.Capabilities = append(obs.Capabilities, c)
			obs.Enforcement[class] = enforced
		} else {
			obs.Enforcement[class] = missing(limitReason)
			obs.Limitations = append(obs.Limitations, string(c)+" is not available on this daemon")
		}
	}
	set(info.MemoryLimit, "resources.memoryBytes", oci.CapMemoryLimit)
	set(info.CPUCfsQuota, "resources.milliCpu", oci.CapCPULimit)
	set(info.PidsLimit, "resources.pids", oci.CapPIDsLimit)
	sort.Slice(obs.Capabilities, func(i, j int) bool { return obs.Capabilities[i] < obs.Capabilities[j] })
	return obs
}

func normalizeArch(a string) string {
	switch strings.ToLower(strings.TrimSpace(a)) {
	case "x86_64", "x86-64", "amd64":
		return "amd64"
	case "aarch64", "arm64":
		return "arm64"
	}
	return strings.ToLower(strings.TrimSpace(a))
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

// lastJSON returns the last non-empty line, so warnings printed before the JSON are ignored.
func lastJSON(b []byte) []byte {
	lines := bytes.Split(bytes.TrimSpace(b), []byte("\n"))
	return bytes.TrimSpace(lines[len(lines)-1])
}

// ---- images ----

func (e *Engine) imageID(ctx context.Context, op oci.Operation, ref string) (string, error) {
	out, err := e.run(ctx, op, Command{Args: []string{"image", "inspect", "--format", "{{.Id}}", ref}})
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(lastJSON(out.Stdout))), nil
}

// Pull implements oci.Engine.
func (e *Engine) Pull(ctx context.Context, r oci.PullRequest) (oci.PullResult, error) {
	if err := r.Validate(); err != nil {
		return oci.PullResult{}, err
	}
	args := []string{"pull", "--quiet"}
	if r.Platform != "" {
		args = append(args, "--platform", r.Platform)
	}
	if _, err := e.run(ctx, oci.OpPull, Command{Args: append(args, r.Image)}); err != nil {
		return oci.PullResult{}, err
	}
	id, err := e.imageID(ctx, oci.OpPull, r.Image)
	if err != nil {
		return oci.PullResult{}, err
	}
	return oci.PullResult{Version: oci.Version, Image: r.Image, ID: id}, nil
}

// Build implements oci.Engine.
func (e *Engine) Build(ctx context.Context, r oci.BuildRequest) (oci.BuildResult, error) {
	if err := r.Validate(); err != nil {
		return oci.BuildResult{}, err
	}
	args := []string{"build", "--quiet", "--tag", r.Tag}
	if r.File != "" {
		args = append(args, "--file", r.File)
	}
	if r.Target != "" {
		args = append(args, "--target", r.Target)
	}
	if r.Platform != "" {
		args = append(args, "--platform", r.Platform)
	}
	for _, k := range sortedKeys(r.Args) {
		args = append(args, "--build-arg", k+"="+r.Args[k])
	}
	for _, k := range sortedKeys(r.Labels) {
		args = append(args, "--label", k+"="+r.Labels[k])
	}
	if _, err := e.run(ctx, oci.OpBuild, Command{Args: append(args, "--", r.Context)}); err != nil {
		return oci.BuildResult{}, err
	}
	id, err := e.imageID(ctx, oci.OpBuild, r.Tag)
	if err != nil {
		return oci.BuildResult{}, err
	}
	return oci.BuildResult{Version: oci.Version, Image: r.Tag, ID: id}, nil
}

// ---- containers ----

// CreateArgs returns the docker arguments for a validated specification. It is exported
// so tests and callers can see exactly what Create runs.
func CreateArgs(s oci.ContainerSpec) []string {
	args := []string{"create", "--name", s.Name, "--security-opt", "no-new-privileges"}
	if s.Platform != "" {
		args = append(args, "--platform", s.Platform)
	}
	for _, k := range sortedKeys(s.Labels) {
		args = append(args, "--label", k+"="+s.Labels[k])
	}
	for _, v := range s.Environment {
		args = append(args, "--env", v.Name+"="+v.Value)
	}
	for _, v := range s.Secrets {
		args = append(args, "--env", v.Name) // the value comes from the CLI's environment
	}
	for _, p := range s.Ports {
		value := strconv.Itoa(p.ContainerPort)
		if p.HostIP != "" || p.HostPort != 0 {
			host := ""
			if p.HostPort != 0 {
				host = strconv.Itoa(p.HostPort)
			}
			value = net.JoinHostPort(p.HostIP, host) + ":" + value
			if p.HostIP == "" {
				value = strings.TrimPrefix(value, ":")
			}
		}
		if p.Protocol == "udp" {
			value += "/udp"
		}
		args = append(args, "--publish", value)
	}
	for _, m := range s.Mounts {
		fields := []string{"type=" + m.Type}
		if m.Source != "" {
			fields = append(fields, "source="+m.Source)
		}
		fields = append(fields, "target="+m.Target)
		if m.ReadOnly {
			fields = append(fields, "readonly")
		}
		args = append(args, "--mount", csvLine(fields))
	}
	for _, d := range s.Devices {
		value := d.Source
		if d.Target != "" || d.Permissions != "" {
			value += ":" + firstNonEmpty(d.Target, d.Source)
		}
		if d.Permissions != "" {
			value += ":" + d.Permissions
		}
		args = append(args, "--device", value)
	}
	if s.Resources.MemoryBytes > 0 {
		args = append(args, "--memory", strconv.FormatInt(s.Resources.MemoryBytes, 10))
	}
	if s.Resources.MilliCPU > 0 {
		args = append(args, "--cpus", strconv.FormatFloat(float64(s.Resources.MilliCPU)/1000, 'f', 3, 64))
	}
	if s.Resources.PIDs > 0 {
		args = append(args, "--pids-limit", strconv.FormatInt(s.Resources.PIDs, 10))
	}
	if s.Network != "" {
		args = append(args, "--network", s.Network)
	}
	if s.ReadOnly {
		args = append(args, "--read-only")
	}
	if s.WorkingDir != "" {
		args = append(args, "--workdir", s.WorkingDir)
	}
	if s.User != "" {
		args = append(args, "--user", s.User)
	}
	rest := slices.Clone(s.Command)
	if len(s.Entrypoint) > 0 {
		args = append(args, "--entrypoint", s.Entrypoint[0])
		rest = append(slices.Clone(s.Entrypoint[1:]), rest...)
	}
	args = append(args, "--", s.Image)
	return append(args, rest...)
}

func csvLine(fields []string) string {
	var b strings.Builder
	w := csv.NewWriter(&b)
	_ = w.Write(fields)
	w.Flush()
	return strings.TrimRight(b.String(), "\n")
}

// Create implements oci.Engine. The image is pulled if it is missing.
func (e *Engine) Create(ctx context.Context, r oci.CreateRequest) (oci.CreateResult, error) {
	if err := r.Validate(); err != nil {
		return oci.CreateResult{}, err
	}
	obs, err := e.current(ctx)
	if err != nil {
		return oci.CreateResult{}, err
	}
	if err := oci.CheckSupported(obs, r.Spec); err != nil {
		return oci.CreateResult{}, err
	}
	var env []string
	for _, s := range r.Spec.Secrets {
		if e.cfg.Secrets == nil {
			return oci.CreateResult{}, oci.Unsupported(oci.OpCreate, "no secret resolver is configured")
		}
		value, err := e.cfg.Secrets(ctx, s.Ref)
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return oci.CreateResult{}, oci.Canceled(oci.OpCreate, ctxErr)
			}
			return oci.CreateResult{}, &oci.Error{Code: oci.CodeFailed, Op: oci.OpCreate, Field: "secrets", Msg: "secret reference could not be resolved"}
		}
		env = append(env, s.Name+"="+value)
	}
	out, err := e.run(ctx, oci.OpCreate, Command{Args: CreateArgs(r.Spec), Env: env})
	if err != nil {
		return oci.CreateResult{}, err
	}
	id := strings.TrimSpace(string(lastJSON(out.Stdout)))
	if id == "" || strings.ContainsAny(id, " \t") {
		return oci.CreateResult{}, oci.Errorf(oci.CodeFailed, oci.OpCreate, "docker returned no container ID")
	}
	return oci.CreateResult{Version: oci.Version, ID: id}, nil
}

// Start implements oci.Engine.
func (e *Engine) Start(ctx context.Context, r oci.StartRequest) (oci.StartResult, error) {
	if err := r.Validate(); err != nil {
		return oci.StartResult{}, err
	}
	if _, err := e.run(ctx, oci.OpStart, Command{Args: []string{"start", r.ID}}); err != nil {
		return oci.StartResult{}, err
	}
	return oci.StartResult{Version: oci.Version, ID: r.ID}, nil
}

// Stop implements oci.Engine.
func (e *Engine) Stop(ctx context.Context, r oci.StopRequest) (oci.StopResult, error) {
	if err := r.Validate(); err != nil {
		return oci.StopResult{}, err
	}
	seconds := int(math.Ceil(r.Timeout.Seconds()))
	if r.Timeout == 0 {
		seconds = 10
	}
	_, stopErr := e.run(ctx, oci.OpStop, Command{Args: []string{"stop", "--time", strconv.Itoa(seconds), r.ID}})
	if stopErr != nil && !oci.IsNotFound(stopErr) {
		return oci.StopResult{}, stopErr
	}
	c, err := e.inspect(ctx, oci.OpStop, r.ID)
	if oci.IsNotFound(err) {
		return oci.StopResult{Version: oci.Version, ID: r.ID, Stopped: true, Absent: true}, nil
	}
	if err != nil {
		return oci.StopResult{}, err
	}
	return oci.StopResult{Version: oci.Version, ID: c.ID, Stopped: !c.State.Running}, nil
}

// Remove implements oci.Engine.
func (e *Engine) Remove(ctx context.Context, r oci.RemoveRequest) (oci.RemoveResult, error) {
	if err := r.Validate(); err != nil {
		return oci.RemoveResult{}, err
	}
	args := []string{"rm"}
	if r.Force {
		args = append(args, "--force")
	}
	_, err := e.run(ctx, oci.OpRemove, Command{Args: append(args, r.ID)})
	if oci.IsNotFound(err) {
		return oci.RemoveResult{Version: oci.Version, ID: r.ID, AlreadyAbsent: true}, nil
	}
	if err != nil {
		return oci.RemoveResult{}, err
	}
	return oci.RemoveResult{Version: oci.Version, ID: r.ID}, nil
}

// Inspect implements oci.Engine.
func (e *Engine) Inspect(ctx context.Context, r oci.InspectRequest) (oci.InspectResult, error) {
	if err := r.Validate(); err != nil {
		return oci.InspectResult{}, err
	}
	c, err := e.inspect(ctx, oci.OpInspect, r.ID)
	if err != nil {
		return oci.InspectResult{}, err
	}
	return oci.InspectResult{Version: oci.Version, Container: c}, nil
}

func (e *Engine) inspect(ctx context.Context, op oci.Operation, ref string) (oci.Container, error) {
	out, err := e.run(ctx, op, Command{Args: []string{"container", "inspect", "--format", "{{json .}}", ref}})
	if err != nil {
		return oci.Container{}, err
	}
	var raw inspection
	if err := json.Unmarshal(lastJSON(out.Stdout), &raw); err != nil {
		return oci.Container{}, &oci.Error{Code: oci.CodeFailed, Op: op, Msg: "docker inspect output was invalid"}
	}
	return raw.container(), nil
}

// List implements oci.Engine.
func (e *Engine) List(ctx context.Context, r oci.ListRequest) (oci.ListResult, error) {
	if err := r.Validate(); err != nil {
		return oci.ListResult{}, err
	}
	args := []string{"ps", "--all", "--quiet", "--no-trunc"}
	for _, k := range sortedKeys(r.Labels) {
		args = append(args, "--filter", "label="+k+"="+r.Labels[k])
	}
	if r.Name != "" {
		args = append(args, "--filter", "name=^/"+r.Name+"$")
	}
	out, err := e.run(ctx, oci.OpList, Command{Args: args})
	if err != nil {
		return oci.ListResult{}, err
	}
	res := oci.ListResult{Version: oci.Version, Containers: []oci.Container{}}
	for _, id := range strings.Fields(string(out.Stdout)) {
		c, err := e.inspect(ctx, oci.OpList, id)
		if oci.IsNotFound(err) {
			continue // removed between the listing and the inspection
		}
		if err != nil {
			return oci.ListResult{}, err
		}
		if c.ID != id || (r.Name != "" && c.Name != r.Name) || !hasLabels(c.Labels, r.Labels) {
			continue
		}
		res.Containers = append(res.Containers, c)
	}
	return res, nil
}

func hasLabels(have, want map[string]string) bool {
	for k, v := range want {
		if got, ok := have[k]; !ok || got != v {
			return false
		}
	}
	return true
}

// Logs implements oci.Engine.
func (e *Engine) Logs(ctx context.Context, r oci.LogsRequest) (oci.LogsResult, error) {
	if err := r.Validate(); err != nil {
		return oci.LogsResult{}, err
	}
	r = r.Normalize()
	args := []string{"logs", "--tail", strconv.Itoa(r.Tail)}
	if !r.Since.IsZero() {
		args = append(args, "--since", r.Since.UTC().Format(time.RFC3339Nano))
	}
	out, err := e.run(ctx, oci.OpLogs, Command{Args: append(args, r.ID), MaxOutput: r.MaxBytes, Combined: true, KeepTail: true})
	if err != nil {
		return oci.LogsResult{}, err
	}
	return oci.LogsResult{Version: oci.Version, Data: out.Stdout, Truncated: out.Truncated}, nil
}

// Exec implements oci.Engine. When the timeout ends the CLI is stopped; Docker gives no way
// to kill the process inside the container from here, which the error states.
func (e *Engine) Exec(ctx context.Context, r oci.ExecRequest) (oci.ExecResult, error) {
	if err := r.Validate(); err != nil {
		return oci.ExecResult{}, err
	}
	r = r.Normalize()
	c, err := e.inspect(ctx, oci.OpExec, r.ID)
	if err != nil {
		return oci.ExecResult{}, err
	}
	if !c.State.Running {
		return oci.ExecResult{}, oci.Errorf(oci.CodeConflict, oci.OpExec, "container is not running")
	}
	args := []string{"exec"}
	if r.WorkingDir != "" {
		args = append(args, "--workdir", r.WorkingDir)
	}
	if r.User != "" {
		args = append(args, "--user", r.User)
	}
	for _, v := range r.Environment {
		args = append(args, "--env", v.Name+"="+v.Value)
	}
	args = append(append(args, c.ID), r.Command...)
	execCtx, cancel := context.WithTimeout(ctx, r.Timeout)
	defer cancel()
	if err := execCtx.Err(); err != nil {
		return oci.ExecResult{}, oci.Canceled(oci.OpExec, err)
	}
	res, err := e.cfg.Runner.Run(execCtx, Command{Binary: e.cfg.Binary, Args: e.prefixed(args), MaxOutput: r.MaxBytes})
	if ctxErr := execCtx.Err(); ctxErr != nil {
		return oci.ExecResult{}, &oci.Error{Code: oci.CodeCanceled, Op: oci.OpExec, Msg: "the command may still be running in the container", Err: ctxErr}
	}
	if err != nil {
		return oci.ExecResult{}, &oci.Error{Code: oci.CodeUnavailable, Op: oci.OpExec, Err: err}
	}
	if res.ExitCode == 125 || res.ExitCode == 126 && bytes.Contains(bytes.ToLower(res.Stderr), []byte("oci runtime")) {
		return oci.ExecResult{}, classify(oci.OpExec, res)
	}
	return oci.ExecResult{Version: oci.Version, ExitCode: res.ExitCode, Stdout: res.Stdout, Stderr: res.Stderr, Truncated: res.Truncated}, nil
}

func (e *Engine) prefixed(args []string) []string {
	if e.cfg.Context == "" {
		return args
	}
	return append([]string{"--context", e.cfg.Context}, args...)
}

// ---- optional capabilities ----

// EnsureNetwork implements oci.NetworkEngine.
func (e *Engine) EnsureNetwork(ctx context.Context, r oci.NetworkRequest) (oci.NetworkResult, error) {
	if err := r.Validate(oci.OpEnsureNetwork); err != nil {
		return oci.NetworkResult{}, err
	}
	_, err := e.run(ctx, oci.OpEnsureNetwork, Command{Args: []string{"network", "inspect", "--format", "{{.Id}}", r.Name}})
	if err == nil {
		return oci.NetworkResult{Version: oci.Version, Name: r.Name}, nil
	}
	if !oci.IsNotFound(err) {
		return oci.NetworkResult{}, err
	}
	args := []string{"network", "create"}
	if r.Internal {
		args = append(args, "--internal")
	}
	for _, k := range sortedKeys(r.Labels) {
		args = append(args, "--label", k+"="+r.Labels[k])
	}
	if _, err := e.run(ctx, oci.OpEnsureNetwork, Command{Args: append(args, r.Name)}); err != nil {
		return oci.NetworkResult{}, err
	}
	return oci.NetworkResult{Version: oci.Version, Name: r.Name, Created: true}, nil
}

// RemoveNetwork implements oci.NetworkEngine.
func (e *Engine) RemoveNetwork(ctx context.Context, r oci.NetworkRequest) (oci.NetworkResult, error) {
	if err := r.Validate(oci.OpRemoveNetwork); err != nil {
		return oci.NetworkResult{}, err
	}
	_, err := e.run(ctx, oci.OpRemoveNetwork, Command{Args: []string{"network", "rm", r.Name}})
	if oci.IsNotFound(err) {
		return oci.NetworkResult{Version: oci.Version, Name: r.Name}, nil
	}
	if err != nil {
		return oci.NetworkResult{}, err
	}
	return oci.NetworkResult{Version: oci.Version, Name: r.Name, Removed: true}, nil
}

// EnsureVolume implements oci.VolumeEngine.
func (e *Engine) EnsureVolume(ctx context.Context, r oci.VolumeRequest) (oci.VolumeResult, error) {
	if err := r.Validate(oci.OpEnsureVolume); err != nil {
		return oci.VolumeResult{}, err
	}
	_, err := e.run(ctx, oci.OpEnsureVolume, Command{Args: []string{"volume", "inspect", "--format", "{{.Name}}", r.Name}})
	if err == nil {
		return oci.VolumeResult{Version: oci.Version, Name: r.Name}, nil
	}
	if !oci.IsNotFound(err) {
		return oci.VolumeResult{}, err
	}
	args := []string{"volume", "create"}
	for _, k := range sortedKeys(r.Labels) {
		args = append(args, "--label", k+"="+r.Labels[k])
	}
	if _, err := e.run(ctx, oci.OpEnsureVolume, Command{Args: append(args, r.Name)}); err != nil {
		return oci.VolumeResult{}, err
	}
	return oci.VolumeResult{Version: oci.Version, Name: r.Name, Created: true}, nil
}

// RemoveVolume implements oci.VolumeEngine.
func (e *Engine) RemoveVolume(ctx context.Context, r oci.VolumeRequest) (oci.VolumeResult, error) {
	if err := r.Validate(oci.OpRemoveVolume); err != nil {
		return oci.VolumeResult{}, err
	}
	_, err := e.run(ctx, oci.OpRemoveVolume, Command{Args: []string{"volume", "rm", r.Name}})
	if oci.IsNotFound(err) {
		return oci.VolumeResult{Version: oci.Version, Name: r.Name}, nil
	}
	if err != nil {
		return oci.VolumeResult{}, err
	}
	return oci.VolumeResult{Version: oci.Version, Name: r.Name, Removed: true}, nil
}

// Stats implements oci.StatsEngine.
func (e *Engine) Stats(ctx context.Context, r oci.StatsRequest) (oci.StatsResult, error) {
	if err := r.Validate(); err != nil {
		return oci.StatsResult{}, err
	}
	out, err := e.run(ctx, oci.OpStats, Command{Args: []string{"stats", "--no-stream", "--format", "{{json .}}", r.ID}})
	if err != nil {
		return oci.StatsResult{}, err
	}
	var raw struct{ CPUPerc, MemUsage, PIDs string }
	if err := json.Unmarshal(lastJSON(out.Stdout), &raw); err != nil {
		return oci.StatsResult{}, &oci.Error{Code: oci.CodeFailed, Op: oci.OpStats, Msg: "docker stats output was invalid"}
	}
	res := oci.StatsResult{Version: oci.Version}
	res.CPUPercent, _ = strconv.ParseFloat(strings.TrimSuffix(strings.TrimSpace(raw.CPUPerc), "%"), 64)
	used, limit, _ := strings.Cut(raw.MemUsage, "/")
	res.MemoryBytes = parseSize(used)
	res.MemoryLimitBytes = parseSize(limit)
	res.PIDs, _ = strconv.ParseInt(strings.TrimSpace(raw.PIDs), 10, 64)
	return res, nil
}

func parseSize(s string) int64 {
	s = strings.TrimSpace(s)
	units := []struct {
		suffix string
		mult   float64
	}{{"TiB", 1 << 40}, {"GiB", 1 << 30}, {"MiB", 1 << 20}, {"KiB", 1 << 10}, {"TB", 1e12}, {"GB", 1e9}, {"MB", 1e6}, {"kB", 1e3}, {"KB", 1e3}, {"B", 1}}
	for _, u := range units {
		if strings.HasSuffix(s, u.suffix) {
			v, err := strconv.ParseFloat(strings.TrimSpace(strings.TrimSuffix(s, u.suffix)), 64)
			if err != nil {
				return 0
			}
			return int64(v * u.mult)
		}
	}
	v, _ := strconv.ParseInt(s, 10, 64)
	return v
}

func sortedKeys[T any](m map[string]T) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// ---- inspect projection ----

type inspection struct {
	ID     string `json:"Id"`
	Name   string `json:"Name"`
	Image  string `json:"Image"`
	Config struct {
		Image      string            `json:"Image"`
		Labels     map[string]string `json:"Labels"`
		Entrypoint []string          `json:"Entrypoint"`
		Cmd        []string          `json:"Cmd"`
		Env        []string          `json:"Env"`
		WorkingDir string            `json:"WorkingDir"`
		User       string            `json:"User"`
	} `json:"Config"`
	HostConfig struct {
		Memory         int64  `json:"Memory"`
		NanoCpus       int64  `json:"NanoCpus"`
		PidsLimit      *int64 `json:"PidsLimit"`
		NetworkMode    string `json:"NetworkMode"`
		ReadonlyRootfs bool   `json:"ReadonlyRootfs"`
		Devices        []struct {
			PathOnHost        string `json:"PathOnHost"`
			PathInContainer   string `json:"PathInContainer"`
			CgroupPermissions string `json:"CgroupPermissions"`
		} `json:"Devices"`
	} `json:"HostConfig"`
	Mounts []struct {
		Type        string `json:"Type"`
		Name        string `json:"Name"`
		Source      string `json:"Source"`
		Destination string `json:"Destination"`
		RW          bool   `json:"RW"`
	} `json:"Mounts"`
	State struct {
		Status     string `json:"Status"`
		Running    bool   `json:"Running"`
		Pid        int    `json:"Pid"`
		ExitCode   int    `json:"ExitCode"`
		StartedAt  string `json:"StartedAt"`
		FinishedAt string `json:"FinishedAt"`
		Health     *struct {
			Status string `json:"Status"`
		} `json:"Health"`
	} `json:"State"`
	NetworkSettings struct {
		Ports map[string][]struct {
			HostIP   string `json:"HostIp"`
			HostPort string `json:"HostPort"`
		} `json:"Ports"`
	} `json:"NetworkSettings"`
}

func (raw inspection) container() oci.Container {
	c := oci.Container{
		ID: raw.ID, Name: strings.TrimPrefix(raw.Name, "/"), Image: raw.Config.Image, ImageID: raw.Image,
		Labels: raw.Config.Labels, Entrypoint: raw.Config.Entrypoint, Command: raw.Config.Cmd,
		WorkingDir: raw.Config.WorkingDir, User: raw.Config.User, Network: raw.HostConfig.NetworkMode,
		ReadOnly: raw.HostConfig.ReadonlyRootfs, EnvDigests: map[string]string{},
	}
	for _, kv := range raw.Config.Env {
		k, v, _ := strings.Cut(kv, "=")
		c.EnvDigests[k] = oci.EnvDigest(v)
	}
	c.Resources.MemoryBytes = raw.HostConfig.Memory
	c.Resources.MilliCPU = raw.HostConfig.NanoCpus / 1_000_000
	if raw.HostConfig.PidsLimit != nil && *raw.HostConfig.PidsLimit > 0 {
		c.Resources.PIDs = *raw.HostConfig.PidsLimit
	}
	for _, m := range raw.Mounts {
		source := m.Source
		if m.Type == oci.MountVolume {
			source = m.Name
		}
		if m.Type == oci.MountTmpfs {
			source = ""
		}
		c.Mounts = append(c.Mounts, oci.Mount{Type: m.Type, Source: source, Target: m.Destination, ReadOnly: !m.RW})
	}
	for _, d := range raw.HostConfig.Devices {
		c.Devices = append(c.Devices, oci.Device{Source: d.PathOnHost, Target: d.PathInContainer, Permissions: d.CgroupPermissions})
	}
	keys := sortedKeys(raw.NetworkSettings.Ports)
	for _, key := range keys {
		portText, proto, _ := strings.Cut(key, "/")
		port, _ := strconv.Atoi(portText)
		for _, b := range raw.NetworkSettings.Ports[key] {
			hostPort, _ := strconv.Atoi(b.HostPort)
			c.Ports = append(c.Ports, oci.Port{ContainerPort: port, Protocol: proto, HostIP: b.HostIP, HostPort: hostPort})
		}
	}
	c.State = oci.State{Status: raw.State.Status, Running: raw.State.Running, PID: raw.State.Pid, ExitCode: raw.State.ExitCode}
	switch c.State.Status {
	case oci.StatusCreated, oci.StatusRunning, oci.StatusPaused, oci.StatusExited, oci.StatusDead:
	case "restarting":
		c.State.Status = oci.StatusRunning
	case "removing":
		c.State.Status = oci.StatusDead
	default:
		c.State.Status = oci.StatusUnknown
	}
	if raw.State.Health != nil {
		c.State.Health = raw.State.Health.Status
	}
	c.State.StartedAt = parseTime(raw.State.StartedAt)
	c.State.FinishedAt = parseTime(raw.State.FinishedAt)
	return c
}

func parseTime(s string) time.Time {
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil || t.Year() <= 1 {
		return time.Time{}
	}
	return t
}

// String describes the engine for logs without exposing configuration secrets.
func (e *Engine) String() string { return fmt.Sprintf("docker(%s)", e.cfg.Binary) }
