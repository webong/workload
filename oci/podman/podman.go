// Package podman is the oci engine for Podman, driven through the podman CLI so that
// workload keeps to the standard library. Podman's conventions (its info document, inspect
// fields, state names, error texts and OCI runtimes) stay in this package; shared code
// sees only the oci contract and this engine's declared capabilities.
//
// On macOS and Windows the CLI reaches a Podman machine; the observation then describes
// that machine's Linux host, which is where containers run.
package podman

import (
	"bytes"
	"context"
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
	"github.com/webong/workload/oci/internal/cli"
)

// The CLI runner is shared by the CLI-driven engines; these names keep it reachable here.
type (
	// Command is one CLI invocation.
	Command = cli.Command
	// Result is a finished invocation. A non-zero ExitCode is not an error of Run.
	Result = cli.Result
	// Runner runs CLI commands.
	Runner = cli.Runner
	// ExecRunner runs commands as child processes.
	ExecRunner = cli.ExecRunner
	// SecretResolver returns the value of a secret reference. It is called only during
	// Create, and the value reaches the container through the CLI process environment,
	// never through its arguments.
	SecretResolver = cli.SecretResolver
)

// Config configures the engine.
type Config struct {
	// Binary is the podman CLI; default "podman".
	Binary string
	// Connection selects a Podman system connection on every invocation, without changing
	// the default connection.
	Connection string
	Runner     Runner
	Secrets    SecretResolver
	Now        func() time.Time
}

// Engine is the Podman engine.
type Engine struct {
	cfg Config

	mu       sync.Mutex
	observed oci.Observation
	expires  time.Time
}

// observationTTL bounds how long Create relies on an earlier observation.
const observationTTL = time.Minute

var (
	_ oci.Engine        = (*Engine)(nil)
	_ oci.NetworkEngine = (*Engine)(nil)
	_ oci.VolumeEngine  = (*Engine)(nil)
	_ oci.StatsEngine   = (*Engine)(nil)
	_ oci.EventsEngine  = (*Engine)(nil)
)

// New returns a Podman engine.
func New(cfg Config) *Engine {
	if cfg.Binary == "" {
		cfg.Binary = "podman"
	}
	if cfg.Runner == nil {
		cfg.Runner = ExecRunner{}
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &Engine{cfg: cfg}
}

// String describes the engine for logs without exposing configuration secrets.
func (e *Engine) String() string { return fmt.Sprintf("podman(%s)", e.cfg.Binary) }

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

func (e *Engine) args(args []string) []string {
	if e.cfg.Connection == "" {
		return args
	}
	return append([]string{"--connection", e.cfg.Connection}, args...)
}

// run invokes the CLI and classifies failures. A non-zero exit becomes an *oci.Error.
func (e *Engine) run(ctx context.Context, op oci.Operation, c Command) (Result, error) {
	if err := ctx.Err(); err != nil {
		return Result{}, oci.Canceled(op, err)
	}
	c.Binary = e.cfg.Binary
	c.Args = e.args(c.Args)
	res, err := e.cfg.Runner.Run(ctx, c)
	if ctxErr := ctx.Err(); ctxErr != nil {
		return res, oci.Canceled(op, ctxErr)
	}
	if err != nil {
		if errors.Is(err, exec.ErrNotFound) {
			return res, &oci.Error{Code: oci.CodeUnavailable, Op: op, Msg: "podman CLI is not installed"}
		}
		return res, &oci.Error{Code: oci.CodeUnavailable, Op: op, Err: err}
	}
	if res.ExitCode != 0 {
		return res, classify(op, res)
	}
	return res, nil
}

func classify(op oci.Operation, res Result) *oci.Error {
	text := cli.ErrorText(res)
	lower := strings.ToLower(text)
	code := oci.CodeFailed
	switch {
	case strings.Contains(lower, "cannot connect to podman"), strings.Contains(lower, "unable to connect to podman"),
		strings.Contains(lower, "connection refused"), strings.Contains(lower, "podman machine"):
		code = oci.CodeUnavailable
	case strings.Contains(lower, "no such container"), strings.Contains(lower, "no such object"),
		strings.Contains(lower, "no container with name or id"), strings.Contains(lower, "image not known"),
		strings.Contains(lower, "no such image"), strings.Contains(lower, "no such volume"),
		strings.Contains(lower, "network not found"), strings.Contains(lower, "unable to find network"),
		strings.Contains(lower, "manifest unknown"), strings.Contains(lower, "repository does not exist"),
		strings.Contains(lower, "name unknown"):
		code = oci.CodeNotFound
	case strings.Contains(lower, "already in use"), strings.Contains(lower, "container state improper"),
		strings.Contains(lower, "as it is running"), strings.Contains(lower, "is not running"),
		strings.Contains(lower, "is being used"):
		code = oci.CodeConflict
	}
	return &oci.Error{Code: code, Op: op, Msg: cli.FirstLine(text)}
}

// ---- observe ----

type systemInfo struct {
	Host struct {
		Arch              string   `json:"arch"`
		OS                string   `json:"os"`
		CgroupVersion     string   `json:"cgroupVersion"`
		CgroupControllers []string `json:"cgroupControllers"`
		OCIRuntime        struct {
			Name string `json:"name"`
		} `json:"ociRuntime"`
		Security struct {
			Rootless bool `json:"rootless"`
		} `json:"security"`
	} `json:"host"`
	Version struct {
		Version string `json:"Version"`
	} `json:"version"`
}

// kernelRuntimes serve container syscalls from a separate kernel.
var kernelRuntimes = []string{"krun", "runsc", "kata", "kata-runtime", "kata-qemu", "kata-fc"}

// Observe implements oci.Engine.
func (e *Engine) Observe(ctx context.Context, r oci.ObserveRequest) (oci.Observation, error) {
	if err := r.Validate(); err != nil {
		return oci.Observation{}, err
	}
	obs := oci.Observation{Version: oci.Version, Engine: "podman", Capabilities: []oci.Capability{}, ObservedAt: e.cfg.Now().UTC()}
	out, err := e.run(ctx, oci.OpObserve, Command{Args: []string{"info", "--format", "json"}})
	if err != nil {
		if oci.CodeOf(err) == oci.CodeCanceled {
			return oci.Observation{}, err
		}
		obs.Error = err.Error()
		return obs, nil
	}
	var info systemInfo
	if err := json.Unmarshal(cli.JSONStart(out.Stdout), &info); err != nil || info.Version.Version == "" {
		obs.Error = "podman info was invalid"
		return obs, nil
	}
	return describe(obs, info), nil
}

func describe(obs oci.Observation, info systemInfo) oci.Observation {
	obs.Available = true
	obs.EngineVersion = info.Version.Version
	obs.OS = strings.ToLower(info.Host.OS)
	obs.Arch = cli.NormalizeArch(info.Host.Arch)
	obs.Rootless = info.Host.Security.Rootless
	obs.Boundary = "container"
	if slices.Contains(kernelRuntimes, info.Host.OCIRuntime.Name) {
		obs.Boundary = "kernel"
	}
	obs.Capabilities = []oci.Capability{
		oci.CapImagePull, oci.CapImageBuild, oci.CapContainer, oci.CapLogs, oci.CapExec, oci.CapExecTerminate, oci.CapPortPublish,
		oci.CapMountBind, oci.CapMountVolume, oci.CapMountTmpfs, oci.CapDevices, oci.CapNetworkNone, oci.CapNetworkNamed,
		oci.CapReadOnlyRootFS, oci.CapNoNewPrivileges, oci.CapSecretEnv, oci.CapNetwork, oci.CapVolume, oci.CapStats,
		oci.CapEvents,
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
	// A limit works only where its cgroup controller is available to this Podman: rootful
	// Podman has them all; rootless Podman has the controllers delegated to its user on
	// cgroup v2, and none on cgroup v1.
	controllers := info.Host.CgroupControllers
	if !obs.Rootless && len(controllers) == 0 {
		controllers = []string{"memory", "cpu", "pids"}
	}
	if obs.Rootless && info.Host.CgroupVersion != "v2" {
		controllers = nil
	}
	limitReason := "unsupported"
	if obs.Rootless {
		limitReason = "permission" // the controller is not delegated to this user
	}
	set := func(controller, class string, c oci.Capability) {
		if slices.Contains(controllers, controller) {
			obs.Capabilities = append(obs.Capabilities, c)
			obs.Enforcement[class] = enforced
			return
		}
		obs.Enforcement[class] = missing(limitReason)
		obs.Limitations = append(obs.Limitations, string(c)+" is not available: the "+controller+" cgroup controller is missing")
	}
	set("memory", "resources.memoryBytes", oci.CapMemoryLimit)
	set("cpu", "resources.milliCpu", oci.CapCPULimit)
	set("pids", "resources.pids", oci.CapPIDsLimit)
	sort.Slice(obs.Capabilities, func(i, j int) bool { return obs.Capabilities[i] < obs.Capabilities[j] })
	return obs
}

// ---- images ----

func (e *Engine) imageID(ctx context.Context, op oci.Operation, ref string) (string, error) {
	out, err := e.run(ctx, op, Command{Args: []string{"image", "inspect", "--format", "{{.Id}}", ref}})
	if err != nil {
		return "", err
	}
	return string(cli.LastLine(out.Stdout)), nil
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
	for _, k := range cli.SortedKeys(r.Args) {
		args = append(args, "--build-arg", k+"="+r.Args[k])
	}
	for _, k := range cli.SortedKeys(r.Labels) {
		args = append(args, "--label", k+"="+r.Labels[k])
	}
	if _, err := e.run(ctx, oci.OpBuild, Command{Args: append(args, r.Context)}); err != nil {
		return oci.BuildResult{}, err
	}
	id, err := e.imageID(ctx, oci.OpBuild, r.Tag)
	if err != nil {
		return oci.BuildResult{}, err
	}
	return oci.BuildResult{Version: oci.Version, Image: r.Tag, ID: id}, nil
}

// ---- containers ----

// CreateArgs returns the podman arguments for a validated specification. It is exported
// so tests and callers can see exactly what Create runs.
func CreateArgs(s oci.ContainerSpec) []string {
	args := []string{"create", "--name", s.Name, "--security-opt", "no-new-privileges"}
	if s.Platform != "" {
		args = append(args, "--platform", s.Platform)
	}
	for _, k := range cli.SortedKeys(s.Labels) {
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
		args = append(args, "--mount", cli.CSVLine(fields))
	}
	for _, d := range s.Devices {
		value := d.Source
		if d.Target != "" || d.Permissions != "" {
			value += ":" + cli.FirstNonEmpty(d.Target, d.Source)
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
		// A JSON array sets the whole entrypoint, so no argument is shifted into the command.
		entrypoint, _ := json.Marshal(s.Entrypoint)
		args = append(args, "--entrypoint", string(entrypoint))
	}
	args = append(args, "--", s.Image)
	return append(args, rest...)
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
	env, err := cli.SecretEnv(ctx, e.cfg.Secrets, r.Spec.Secrets)
	if err != nil {
		return oci.CreateResult{}, err
	}
	out, err := e.run(ctx, oci.OpCreate, Command{Args: CreateArgs(r.Spec), Env: env})
	if err != nil {
		return oci.CreateResult{}, err
	}
	id := string(cli.LastLine(out.Stdout))
	if id == "" || strings.ContainsAny(id, " \t") {
		return oci.CreateResult{}, oci.Errorf(oci.CodeFailed, oci.OpCreate, "podman returned no container ID")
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

// Stop implements oci.Engine. The result is confirmed by inspecting the container.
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
	if err := json.Unmarshal(cli.JSONStart(out.Stdout), &raw); err != nil {
		return oci.Container{}, &oci.Error{Code: oci.CodeFailed, Op: op, Msg: "podman inspect output was invalid"}
	}
	return raw.container(), nil
}

// List implements oci.Engine.
func (e *Engine) List(ctx context.Context, r oci.ListRequest) (oci.ListResult, error) {
	if err := r.Validate(); err != nil {
		return oci.ListResult{}, err
	}
	res := oci.ListResult{Version: oci.Version, Containers: []oci.Container{}}
	ids := []string{}
	if r.Name != "" {
		// Names are unique, and how "ps --filter name=" matches differs between Podman
		// versions; inspecting the name matches it exactly.
		c, err := e.inspect(ctx, oci.OpList, r.Name)
		if oci.IsNotFound(err) {
			return res, nil
		}
		if err != nil {
			return oci.ListResult{}, err
		}
		ids = append(ids, c.ID)
	} else {
		args := []string{"ps", "--all", "--quiet", "--no-trunc"}
		for _, k := range cli.SortedKeys(r.Labels) {
			args = append(args, "--filter", "label="+k+"="+r.Labels[k])
		}
		out, err := e.run(ctx, oci.OpList, Command{Args: args})
		if err != nil {
			return oci.ListResult{}, err
		}
		ids = strings.Fields(string(out.Stdout))
	}
	for _, id := range ids {
		c, err := e.inspect(ctx, oci.OpList, id)
		if oci.IsNotFound(err) {
			continue // removed between the listing and the inspection
		}
		if err != nil {
			return oci.ListResult{}, err
		}
		if c.ID != id || (r.Name != "" && c.Name != r.Name) || !cli.HasLabels(c.Labels, r.Labels) {
			continue
		}
		res.Containers = append(res.Containers, c)
	}
	return res, nil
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

// Exec implements oci.Engine. When the timeout or ctx ends while the command runs, the CLI
// is stopped and the command's processes, marked through their environment, are
// terminated inside the container by a second exec, which needs a POSIX shell, grep and
// kill in the image. The error matches oci.ErrExecTerminated only when that exec confirmed
// that none remain; otherwise it says the command may still be running.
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
	marker := cli.NewExecMarker()
	args = append(args, "--env", cli.ExecMarker(marker))
	args = append(append(args, c.ID), r.Command...)
	execCtx, cancel := context.WithTimeout(ctx, r.Timeout)
	defer cancel()
	if err := execCtx.Err(); err != nil {
		return oci.ExecResult{}, oci.Canceled(oci.OpExec, err)
	}
	res, err := e.cfg.Runner.Run(execCtx, Command{Binary: e.cfg.Binary, Args: e.args(args), MaxOutput: r.MaxBytes})
	if ctxErr := execCtx.Err(); ctxErr != nil {
		return oci.ExecResult{}, e.terminate(ctx, c.ID, r.User, marker, ctxErr)
	}
	if err != nil {
		return oci.ExecResult{}, &oci.Error{Code: oci.CodeUnavailable, Op: oci.OpExec, Err: err}
	}
	// Podman exits 125 for its own errors; 126 and 127 are the command's (not executable,
	// not found) and are reported as its exit code.
	if res.ExitCode == 125 {
		return oci.ExecResult{}, classify(oci.OpExec, res)
	}
	return oci.ExecResult{Version: oci.Version, ExitCode: res.ExitCode, Stdout: res.Stdout, Stderr: res.Stderr, Truncated: res.Truncated}, nil
}

// terminate kills the processes of a timed-out exec inside the container, as the exec's
// user, and reports whether none remain.
func (e *Engine) terminate(ctx context.Context, id, user, marker string, cause error) error {
	args := []string{"exec"}
	if user != "" {
		args = append(args, "--user", user)
	}
	args = append(append(args, id), cli.TerminateCommand(marker)...)
	return cli.TerminateExec(ctx, e.cfg.Runner, Command{Binary: e.cfg.Binary, Args: e.args(args)}, cause)
}

// ---- optional capabilities ----

// exists runs a podman "exists" command, which exits 1 for a missing object.
func (e *Engine) exists(ctx context.Context, op oci.Operation, kind, name string) (bool, error) {
	res, err := e.run(ctx, op, Command{Args: []string{kind, "exists", name}})
	if err == nil {
		return true, nil
	}
	if res.ExitCode == 1 && oci.CodeOf(err) != oci.CodeUnavailable {
		return false, nil
	}
	return false, err
}

// EnsureNetwork implements oci.NetworkEngine.
func (e *Engine) EnsureNetwork(ctx context.Context, r oci.NetworkRequest) (oci.NetworkResult, error) {
	if err := r.Validate(oci.OpEnsureNetwork); err != nil {
		return oci.NetworkResult{}, err
	}
	ok, err := e.exists(ctx, oci.OpEnsureNetwork, "network", r.Name)
	if err != nil {
		return oci.NetworkResult{}, err
	}
	if ok {
		return oci.NetworkResult{Version: oci.Version, Name: r.Name}, nil
	}
	args := []string{"network", "create"}
	if r.Internal {
		args = append(args, "--internal")
	}
	for _, k := range cli.SortedKeys(r.Labels) {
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
	ok, err := e.exists(ctx, oci.OpRemoveNetwork, "network", r.Name)
	if err != nil || !ok {
		return oci.NetworkResult{Version: oci.Version, Name: r.Name}, err
	}
	_, err = e.run(ctx, oci.OpRemoveNetwork, Command{Args: []string{"network", "rm", r.Name}})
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
	ok, err := e.exists(ctx, oci.OpEnsureVolume, "volume", r.Name)
	if err != nil {
		return oci.VolumeResult{}, err
	}
	if ok {
		return oci.VolumeResult{Version: oci.Version, Name: r.Name}, nil
	}
	args := []string{"volume", "create"}
	for _, k := range cli.SortedKeys(r.Labels) {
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
	ok, err := e.exists(ctx, oci.OpRemoveVolume, "volume", r.Name)
	if err != nil || !ok {
		return oci.VolumeResult{Version: oci.Version, Name: r.Name}, err
	}
	_, err = e.run(ctx, oci.OpRemoveVolume, Command{Args: []string{"volume", "rm", r.Name}})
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
	out, err := e.run(ctx, oci.OpStats, Command{Args: []string{"stats", "--no-stream", "--format", "json", r.ID}})
	if err != nil {
		return oci.StatsResult{}, err
	}
	var raw []struct {
		CPUPercent string `json:"cpu_percent"`
		MemUsage   string `json:"mem_usage"`
		PIDs       string `json:"pids"`
	}
	if err := json.Unmarshal(cli.JSONStart(out.Stdout), &raw); err != nil || len(raw) != 1 {
		return oci.StatsResult{}, &oci.Error{Code: oci.CodeFailed, Op: oci.OpStats, Msg: "podman stats output was invalid"}
	}
	res := oci.StatsResult{Version: oci.Version}
	res.CPUPercent, _ = strconv.ParseFloat(strings.TrimSuffix(strings.TrimSpace(raw[0].CPUPercent), "%"), 64)
	used, limit, _ := strings.Cut(raw[0].MemUsage, "/")
	res.MemoryBytes = cli.ParseSize(used)
	res.MemoryLimitBytes = cli.ParseSize(limit)
	res.PIDs, _ = strconv.ParseInt(strings.TrimSpace(raw[0].PIDs), 10, 64)
	return res, nil
}

// Events implements oci.EventsEngine with "podman events" over the request's window,
// which returns when Until has passed.
func (e *Engine) Events(ctx context.Context, r oci.EventsRequest) (oci.EventsResult, error) {
	if err := r.Validate(); err != nil {
		return oci.EventsResult{}, err
	}
	r = r.Normalize()
	args := []string{"events", "--since", r.Since.UTC().Format(time.RFC3339Nano), "--until", r.Until.UTC().Format(time.RFC3339Nano),
		"--filter", "type=container"}
	for _, k := range cli.SortedKeys(r.Labels) {
		args = append(args, "--filter", "label="+k+"="+r.Labels[k])
	}
	out, err := e.run(ctx, oci.OpEvents, Command{Args: append(args, "--format", "json"), MaxOutput: cli.EventsMaxOutput(r)})
	if err != nil {
		return oci.EventsResult{}, err
	}
	var events []cli.LabeledEvent
	for _, line := range cli.EventLines(out) {
		var raw struct {
			ID         string            `json:"ID"`
			Name       string            `json:"Name"`
			Status     string            `json:"Status"`
			Type       string            `json:"Type"`
			Time       json.RawMessage   `json:"Time"`
			TimeNano   int64             `json:"timeNano"`
			ExitCode   *int              `json:"ContainerExitCode"`
			Attributes map[string]string `json:"Attributes"`
		}
		if json.Unmarshal(line, &raw) != nil || raw.Type != "container" || raw.ID == "" {
			continue
		}
		ev := oci.Event{ID: raw.ID, Name: raw.Name, Raw: raw.Status, Action: eventAction(raw.Status), Time: eventTime(raw.Time, raw.TimeNano)}
		if ev.Action == oci.EventExit {
			ev.ExitCode = raw.ExitCode
		}
		events = append(events, cli.LabeledEvent{Event: ev, Labels: raw.Attributes})
	}
	return cli.EventsResult(r, events, out.Truncated), nil
}

// eventTime reads an event's time: Podman 4 writes an RFC 3339 string, Podman 5 Unix
// seconds with a separate timeNano.
func eventTime(t json.RawMessage, nano int64) time.Time {
	if nano != 0 {
		return time.Unix(0, nano).UTC()
	}
	var text string
	if json.Unmarshal(t, &text) == nil {
		return cli.ParseTime(text).UTC()
	}
	var secs int64
	if json.Unmarshal(t, &secs) == nil && secs > 0 {
		return time.Unix(secs, 0).UTC()
	}
	return time.Time{}
}

// eventAction maps a Podman status onto the normalized set, or "" to leave it out.
func eventAction(status string) string {
	switch status {
	case "create":
		return oci.EventCreate
	case "start":
		return oci.EventStart
	case "died":
		return oci.EventExit
	case "kill":
		return oci.EventKill
	case "oom":
		return oci.EventOOM
	case "stop":
		return oci.EventStop
	case "remove":
		return oci.EventDestroy
	}
	return ""
}

// ---- inspect projection ----

// stringList reads a JSON string array, or a single string as Podman 4 reports an entrypoint.
type stringList []string

func (l *stringList) UnmarshalJSON(b []byte) error {
	if bytes.Equal(bytes.TrimSpace(b), []byte("null")) {
		*l = nil
		return nil
	}
	var one string
	if json.Unmarshal(b, &one) == nil {
		*l = strings.Fields(one)
		return nil
	}
	var many []string
	if err := json.Unmarshal(b, &many); err != nil {
		return err
	}
	*l = many
	return nil
}

type inspection struct {
	ID        string `json:"Id"`
	Name      string `json:"Name"`
	Image     string `json:"Image"`
	ImageName string `json:"ImageName"`
	Config    struct {
		Image      string            `json:"Image"`
		Labels     map[string]string `json:"Labels"`
		Entrypoint stringList        `json:"Entrypoint"`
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
		Healthcheck *struct {
			Status string `json:"Status"`
		} `json:"Healthcheck"`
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
		ID: raw.ID, Name: strings.TrimPrefix(raw.Name, "/"), Image: cli.FirstNonEmpty(raw.Config.Image, raw.ImageName), ImageID: raw.Image,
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
	for _, key := range cli.SortedKeys(raw.NetworkSettings.Ports) {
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
	case "configured", "initialized":
		c.State.Status = oci.StatusCreated
	case "stopping":
		c.State.Status = oci.StatusRunning
	case "stopped":
		c.State.Status = oci.StatusExited
	case "removing":
		c.State.Status = oci.StatusDead
	default:
		c.State.Status = oci.StatusUnknown
	}
	if h := raw.State.Health; h != nil {
		c.State.Health = h.Status
	} else if h := raw.State.Healthcheck; h != nil {
		c.State.Health = h.Status
	}
	c.State.StartedAt = cli.ParseTime(raw.State.StartedAt)
	c.State.FinishedAt = cli.ParseTime(raw.State.FinishedAt)
	return c
}
