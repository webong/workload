// Package applecontainer is the oci engine for Apple's container tool on macOS, driven
// through its CLI ("container") so that workload keeps to the standard library. Every
// container runs in its own lightweight virtual machine, so the boundary is a kernel.
//
// Apple Container's conventions stay in this package: a container's name is its ID,
// published ports need a host port (one is chosen when the launch leaves it open), CPUs
// are whole and memory is set in MiB (at least 200), bind mounts are directories shared
// over virtiofs, and inspection reports neither a PID nor an exit status. The engine declares only what
// the tool provides: no named networks, volumes, devices, PID limits, no-new-privileges,
// stats or events, so requests for them are refused as unsupported.
package applecontainer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"os/exec"
	"runtime"
	"slices"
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
	// Binary is the container CLI; default "container".
	Binary  string
	Runner  Runner
	Secrets SecretResolver
	Now     func() time.Time
	// FreePort returns an unused TCP or UDP port on hostIP, for a published port whose
	// launch leaves the host port open. The default asks the host's network stack.
	FreePort func(protocol, hostIP string) (int, error)
}

// Engine is the Apple Container engine.
type Engine struct {
	cfg Config

	mu       sync.Mutex
	observed oci.Observation
	expires  time.Time
}

// hostPlatform is the platform of the virtual machines this host runs.
var hostPlatform = "linux/" + runtime.GOARCH

const (
	observationTTL = time.Minute
	// maxNameLen is the longest container name the tool accepts.
	maxNameLen = 63
	mib        = 1 << 20
	// minMemory is the least memory the tool gives a container's virtual machine.
	minMemory = 200 * mib
)

var _ oci.Engine = (*Engine)(nil)

// New returns an Apple Container engine.
func New(cfg Config) *Engine {
	if cfg.Binary == "" {
		cfg.Binary = "container"
	}
	if cfg.Runner == nil {
		cfg.Runner = ExecRunner{}
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.FreePort == nil {
		cfg.FreePort = freePort
	}
	return &Engine{cfg: cfg}
}

// String describes the engine for logs without exposing configuration secrets.
func (e *Engine) String() string { return fmt.Sprintf("apple-container(%s)", e.cfg.Binary) }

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
	res, err := e.cfg.Runner.Run(ctx, c)
	if ctxErr := ctx.Err(); ctxErr != nil {
		return res, oci.Canceled(op, ctxErr)
	}
	if err != nil {
		if errors.Is(err, exec.ErrNotFound) {
			return res, &oci.Error{Code: oci.CodeUnavailable, Op: op, Msg: "the container CLI is not installed"}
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
	case strings.Contains(lower, "container system start"), strings.Contains(lower, "apiserver is not running"),
		strings.Contains(lower, "not registered with launchd"), strings.Contains(lower, "xpc connection"),
		strings.Contains(lower, "plugins are unavailable"), strings.Contains(lower, "default kernel not configured"):
		code = oci.CodeUnavailable
	case strings.Contains(lower, "already exists"), strings.Contains(lower, "exists:"), strings.Contains(lower, "is running"),
		strings.Contains(lower, "is not running"), strings.Contains(lower, "not in a running state"):
		code = oci.CodeConflict
	case strings.Contains(lower, "not found"), strings.Contains(lower, "notfound"), strings.Contains(lower, "manifest unknown"),
		strings.Contains(lower, "name unknown"):
		code = oci.CodeNotFound
	case strings.Contains(lower, "invalid"), strings.Contains(lower, "does not exist"), strings.Contains(lower, "is not a directory"),
		strings.Contains(lower, "unsupported mount type"):
		code = oci.CodeInvalid
	}
	return &oci.Error{Code: code, Op: op, Msg: cli.FirstLine(text)}
}

// ---- observe ----

type systemStatus struct {
	Status           string `json:"status"`
	APIServerVersion string `json:"apiServerVersion"`
}

// Observe implements oci.Engine.
func (e *Engine) Observe(ctx context.Context, r oci.ObserveRequest) (oci.Observation, error) {
	if err := r.Validate(); err != nil {
		return oci.Observation{}, err
	}
	obs := oci.Observation{Version: oci.Version, Engine: "apple-container", Capabilities: []oci.Capability{}, ObservedAt: e.cfg.Now().UTC()}
	out, err := e.run(ctx, oci.OpObserve, Command{Args: []string{"system", "status", "--format", "json"}})
	if oci.CodeOf(err) == oci.CodeCanceled {
		return oci.Observation{}, err
	}
	// The status document is printed whether or not the services run.
	var status systemStatus
	_ = json.Unmarshal(cli.JSONStart(out.Stdout), &status)
	switch {
	case status.Status == "running":
	case status.Status != "":
		obs.Error = "container system services are " + status.Status + "; run `container system start`"
		return obs, nil
	case err != nil:
		obs.Error = err.Error()
		return obs, nil
	default:
		obs.Error = "container system status was invalid"
		return obs, nil
	}
	return describe(obs, status), nil
}

func describe(obs oci.Observation, status systemStatus) oci.Observation {
	obs.Available = true
	// The tool reports "container-apiserver version 1.2.0 (build: release, commit: …)".
	obs.EngineVersion = status.APIServerVersion
	if _, rest, ok := strings.Cut(status.APIServerVersion, "version "); ok {
		obs.EngineVersion, _, _ = strings.Cut(rest, " ")
	}
	obs.OS = "linux"                             // the guest each container runs
	obs.Arch = cli.NormalizeArch(runtime.GOARCH) // the tool runs on Apple silicon only
	obs.Rootless = true                          // the services and virtual machines run as the user
	obs.Boundary = "kernel"                      // a virtual machine per container
	obs.Capabilities = []oci.Capability{
		oci.CapContainer, oci.CapCPULimit, oci.CapExec, oci.CapExecTerminate, oci.CapImageBuild, oci.CapImagePull, oci.CapLogs, oci.CapMemoryLimit,
		oci.CapMountBind, oci.CapMountTmpfs, oci.CapPortPublish, oci.CapReadOnlyRootFS, oci.CapSecretEnv,
	}
	enforced := oci.Enforcement{Enforced: true}
	missing := oci.Enforcement{Reason: "unsupported"}
	obs.Enforcement = map[string]oci.Enforcement{
		"filesystem":            enforced, // only the image and the declared mounts are visible
		"environment":           enforced, // only declared entries and the image's own defaults
		"devices":               enforced, // the virtual machine has no host devices
		"network.open":          enforced,
		"network.none":          missing,
		"network.ports":         missing,
		"network.proxy":         missing,
		"process":               missing,  // child processes cannot be denied
		"resources.memoryBytes": enforced, // the virtual machine's memory
		"resources.milliCpu":    enforced, // the virtual machine's CPUs
		"resources.pids":        missing,
		"resources.cpuTimeMs":   missing, "resources.wallTimeMs": missing,
		"resources.openFiles": missing, "resources.writeBytes": missing,
		"lifecycle.fresh":               enforced, // a new container has a new root filesystem
		"lifecycle.workspace":           missing,
		"lifecycle.snapshot.filesystem": missing, "lifecycle.snapshot.memory": missing,
	}
	obs.Limitations = []string{
		"CPUs are allocated whole and memory in MiB, at least 200 MiB",
		"bind mounts must be directories",
		"inspection reports no PID or exit status",
	}
	return obs
}

// ---- images ----

func (e *Engine) imageID(ctx context.Context, op oci.Operation, ref string) (string, error) {
	out, err := e.run(ctx, op, Command{Args: []string{"image", "inspect", ref}})
	if err != nil {
		return "", err
	}
	var images []struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(cli.JSONStart(out.Stdout), &images); err != nil || len(images) != 1 {
		return "", &oci.Error{Code: oci.CodeFailed, Op: op, Msg: "container image inspect output was invalid"}
	}
	return images[0].ID, nil
}

// Pull implements oci.Engine.
func (e *Engine) Pull(ctx context.Context, r oci.PullRequest) (oci.PullResult, error) {
	if err := r.Validate(); err != nil {
		return oci.PullResult{}, err
	}
	// Without a platform the tool unpacks every variant of a multi-platform image, each
	// into its own disk image of about a gigabyte; only the host's is needed.
	args := []string{"image", "pull", "--progress", "none", "--platform", cli.FirstNonEmpty(r.Platform, hostPlatform)}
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
	args := []string{"build", "--quiet", "--progress", "plain", "--tag", r.Tag}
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

// check refuses what this tool cannot express, beyond the declared capabilities.
func check(s oci.ContainerSpec) error {
	if len(s.Name) < 2 || len(s.Name) > maxNameLen {
		return &oci.Error{Code: oci.CodeInvalid, Op: oci.OpCreate, Field: "name", Msg: "name must be 2 to 63 characters"}
	}
	if s.Resources.MilliCPU%1000 != 0 {
		return &oci.Error{Code: oci.CodeUnsupported, Op: oci.OpCreate, Field: "resources.milliCpu", Msg: "CPUs are allocated whole"}
	}
	if s.Resources.MemoryBytes%mib != 0 {
		return &oci.Error{Code: oci.CodeUnsupported, Op: oci.OpCreate, Field: "resources.memoryBytes", Msg: "memory is allocated in MiB"}
	}
	if s.Resources.MemoryBytes > 0 && s.Resources.MemoryBytes < minMemory {
		return &oci.Error{Code: oci.CodeUnsupported, Op: oci.OpCreate, Field: "resources.memoryBytes", Msg: "a memory limit below 200 MiB is not supported"}
	}
	for _, m := range s.Mounts {
		// The mount syntax has no quoting.
		if strings.ContainsAny(m.Source+m.Target, ",=") {
			return &oci.Error{Code: oci.CodeUnsupported, Op: oci.OpCreate, Field: "mounts", Msg: "mount paths cannot contain ',' or '='"}
		}
	}
	return nil
}

// CreateArgs returns the container arguments for a validated specification whose ports
// all name a host port. It is exported so tests and callers can see exactly what Create runs.
func CreateArgs(s oci.ContainerSpec) []string {
	args := []string{"create", "--name", s.Name}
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
		value := strconv.Itoa(p.HostPort) + ":" + strconv.Itoa(p.ContainerPort)
		if p.HostIP != "" {
			value = net.JoinHostPort(p.HostIP, strconv.Itoa(p.HostPort)) + ":" + strconv.Itoa(p.ContainerPort)
		}
		if p.Protocol == "udp" {
			value += "/udp"
		}
		args = append(args, "--publish", value)
	}
	for _, m := range s.Mounts {
		switch m.Type {
		case oci.MountTmpfs:
			args = append(args, "--tmpfs", m.Target)
		default:
			value := "type=" + m.Type + ",source=" + m.Source + ",target=" + m.Target
			if m.ReadOnly {
				value += ",readonly"
			}
			args = append(args, "--mount", value)
		}
	}
	if s.Resources.MemoryBytes > 0 {
		args = append(args, "--memory", strconv.FormatInt(s.Resources.MemoryBytes/mib, 10)+"M")
	}
	if s.Resources.MilliCPU > 0 {
		args = append(args, "--cpus", strconv.FormatInt(s.Resources.MilliCPU/1000, 10))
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

// Create implements oci.Engine. The image is pulled if it is missing. A published port
// without a host port is given a free one; another process may take that port before the
// container starts, in which case the start fails.
func (e *Engine) Create(ctx context.Context, r oci.CreateRequest) (oci.CreateResult, error) {
	if err := r.Validate(); err != nil {
		return oci.CreateResult{}, err
	}
	if err := check(r.Spec); err != nil {
		return oci.CreateResult{}, err
	}
	obs, err := e.current(ctx)
	if err != nil {
		return oci.CreateResult{}, err
	}
	if err := oci.CheckSupported(obs, r.Spec); err != nil {
		return oci.CreateResult{}, err
	}
	spec := r.Spec
	spec.Ports = slices.Clone(spec.Ports)
	for i, p := range spec.Ports {
		if p.HostPort != 0 {
			continue
		}
		port, err := e.cfg.FreePort(cli.FirstNonEmpty(p.Protocol, "tcp"), cli.FirstNonEmpty(p.HostIP, "0.0.0.0"))
		if err != nil {
			return oci.CreateResult{}, &oci.Error{Code: oci.CodeFailed, Op: oci.OpCreate, Field: "ports", Msg: "no free host port", Err: err}
		}
		spec.Ports[i].HostPort = port
	}
	env, err := cli.SecretEnv(ctx, e.cfg.Secrets, spec.Secrets)
	if err != nil {
		return oci.CreateResult{}, err
	}
	out, err := e.run(ctx, oci.OpCreate, Command{Args: CreateArgs(spec), Env: env})
	if err != nil {
		return oci.CreateResult{}, err
	}
	id := string(cli.LastLine(out.Stdout))
	if id == "" || strings.ContainsAny(id, " \t") {
		id = spec.Name // the name is the ID
	}
	return oci.CreateResult{Version: oci.Version, ID: id}, nil
}

func freePort(protocol, hostIP string) (int, error) {
	address := net.JoinHostPort(hostIP, "0")
	if protocol == "udp" {
		c, err := net.ListenPacket("udp", address)
		if err != nil {
			return 0, err
		}
		defer c.Close()
		return c.LocalAddr().(*net.UDPAddr).Port, nil
	}
	l, err := net.Listen("tcp", address)
	if err != nil {
		return 0, err
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port, nil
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
	if code := oci.CodeOf(stopErr); code == oci.CodeCanceled || code == oci.CodeUnavailable {
		return oci.StopResult{}, stopErr
	}
	c, err := e.inspect(ctx, oci.OpStop, r.ID)
	if oci.IsNotFound(err) {
		return oci.StopResult{Version: oci.Version, ID: r.ID, Stopped: true, Absent: true}, nil
	}
	if err != nil {
		return oci.StopResult{}, err
	}
	if c.State.Running && stopErr != nil {
		return oci.StopResult{}, stopErr
	}
	return oci.StopResult{Version: oci.Version, ID: c.ID, Stopped: !c.State.Running}, nil
}

// Remove implements oci.Engine. Without Force a running container is refused here, since
// the tool's own refusal is not distinguishable from other failures.
func (e *Engine) Remove(ctx context.Context, r oci.RemoveRequest) (oci.RemoveResult, error) {
	if err := r.Validate(); err != nil {
		return oci.RemoveResult{}, err
	}
	args := []string{"delete"}
	if r.Force {
		args = append(args, "--force")
	} else {
		c, err := e.inspect(ctx, oci.OpRemove, r.ID)
		if oci.IsNotFound(err) {
			return oci.RemoveResult{Version: oci.Version, ID: r.ID, AlreadyAbsent: true}, nil
		}
		if err != nil {
			return oci.RemoveResult{}, err
		}
		if c.State.Running {
			return oci.RemoveResult{}, oci.Errorf(oci.CodeConflict, oci.OpRemove, "container is running")
		}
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

func (e *Engine) inspect(ctx context.Context, op oci.Operation, id string) (oci.Container, error) {
	out, err := e.run(ctx, op, Command{Args: []string{"inspect", id}})
	if err != nil {
		return oci.Container{}, err
	}
	var raw []managed
	if err := json.Unmarshal(cli.JSONStart(out.Stdout), &raw); err != nil {
		return oci.Container{}, &oci.Error{Code: oci.CodeFailed, Op: op, Msg: "container inspect output was invalid"}
	}
	for _, m := range raw {
		if m.ID == id {
			return m.container(), nil
		}
	}
	return oci.Container{}, &oci.Error{Code: oci.CodeNotFound, Op: op, Msg: "container not found"}
}

// List implements oci.Engine. The tool lists every container; the filter applies here.
func (e *Engine) List(ctx context.Context, r oci.ListRequest) (oci.ListResult, error) {
	if err := r.Validate(); err != nil {
		return oci.ListResult{}, err
	}
	out, err := e.run(ctx, oci.OpList, Command{Args: []string{"list", "--all", "--format", "json"}})
	if err != nil {
		return oci.ListResult{}, err
	}
	var raw []managed
	if err := json.Unmarshal(cli.JSONStart(out.Stdout), &raw); err != nil {
		return oci.ListResult{}, &oci.Error{Code: oci.CodeFailed, Op: oci.OpList, Msg: "container list output was invalid"}
	}
	res := oci.ListResult{Version: oci.Version, Containers: []oci.Container{}}
	for _, m := range raw {
		c := m.container()
		if (r.Name != "" && c.Name != r.Name) || !cli.HasLabels(c.Labels, r.Labels) {
			continue
		}
		res.Containers = append(res.Containers, c)
	}
	return res, nil
}

// Logs implements oci.Engine. The tool cannot select logs by time, so Since is refused.
func (e *Engine) Logs(ctx context.Context, r oci.LogsRequest) (oci.LogsResult, error) {
	if err := r.Validate(); err != nil {
		return oci.LogsResult{}, err
	}
	r = r.Normalize()
	if !r.Since.IsZero() {
		return oci.LogsResult{}, &oci.Error{Code: oci.CodeUnsupported, Op: oci.OpLogs, Field: "since", Msg: "logs cannot be selected by time"}
	}
	out, err := e.run(ctx, oci.OpLogs, Command{Args: []string{"logs", "-n", strconv.Itoa(r.Tail), r.ID}, MaxOutput: r.MaxBytes, Combined: true, KeepTail: true})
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
	res, err := e.cfg.Runner.Run(execCtx, Command{Binary: e.cfg.Binary, Args: args, MaxOutput: r.MaxBytes})
	if ctxErr := execCtx.Err(); ctxErr != nil {
		return oci.ExecResult{}, e.terminate(ctx, c.ID, r.User, marker, ctxErr)
	}
	if err != nil {
		return oci.ExecResult{}, &oci.Error{Code: oci.CodeUnavailable, Op: oci.OpExec, Err: err}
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
	return cli.TerminateExec(ctx, e.cfg.Runner, Command{Binary: e.cfg.Binary, Args: args}, cause)
}

// ---- inspect projection ----

// managed is a container as "container inspect" and "container list --format json" print it.
type managed struct {
	ID            string `json:"id"`
	Configuration struct {
		ID    string `json:"id"`
		Image struct {
			Reference  string `json:"reference"`
			Descriptor struct {
				Digest string `json:"digest"`
			} `json:"descriptor"`
		} `json:"image"`
		Mounts []struct {
			Type        map[string]json.RawMessage `json:"type"`
			Source      string                     `json:"source"`
			Destination string                     `json:"destination"`
			Options     []string                   `json:"options"`
		} `json:"mounts"`
		PublishedPorts []struct {
			HostAddress   json.RawMessage `json:"hostAddress"`
			HostPort      int             `json:"hostPort"`
			ContainerPort int             `json:"containerPort"`
			Proto         string          `json:"proto"`
		} `json:"publishedPorts"`
		Labels      map[string]string `json:"labels"`
		InitProcess struct {
			Executable       string                     `json:"executable"`
			Arguments        []string                   `json:"arguments"`
			Environment      []string                   `json:"environment"`
			WorkingDirectory string                     `json:"workingDirectory"`
			User             map[string]json.RawMessage `json:"user"`
		} `json:"initProcess"`
		Resources struct {
			CPUs          int64 `json:"cpus"`
			MemoryInBytes int64 `json:"memoryInBytes"`
		} `json:"resources"`
		ReadOnly bool `json:"readOnly"`
	} `json:"configuration"`
	Status struct {
		State       string `json:"state"`
		StartedDate string `json:"startedDate"`
	} `json:"status"`
}

func (m managed) container() oci.Container {
	cfg := m.Configuration
	id := cli.FirstNonEmpty(m.ID, cfg.ID)
	c := oci.Container{
		ID: id, Name: id, Image: cfg.Image.Reference, ImageID: cfg.Image.Descriptor.Digest, Labels: cfg.Labels,
		Command: cfg.InitProcess.Arguments, WorkingDir: cfg.InitProcess.WorkingDirectory, ReadOnly: cfg.ReadOnly,
		EnvDigests: map[string]string{},
	}
	if cfg.InitProcess.Executable != "" {
		c.Entrypoint = []string{cfg.InitProcess.Executable}
	}
	c.User = user(cfg.InitProcess.User)
	for _, kv := range cfg.InitProcess.Environment {
		k, v, _ := strings.Cut(kv, "=")
		c.EnvDigests[k] = oci.EnvDigest(v)
	}
	c.Resources.MemoryBytes = cfg.Resources.MemoryInBytes
	c.Resources.MilliCPU = cfg.Resources.CPUs * 1000
	for _, fs := range cfg.Mounts {
		mount := oci.Mount{Source: fs.Source, Target: fs.Destination, ReadOnly: slices.Contains(fs.Options, "ro")}
		switch {
		case fs.Type["virtiofs"] != nil:
			mount.Type = oci.MountBind
		case fs.Type["tmpfs"] != nil:
			mount.Type, mount.Source = oci.MountTmpfs, ""
		case fs.Type["volume"] != nil:
			var v struct {
				Name string `json:"name"`
			}
			_ = json.Unmarshal(fs.Type["volume"], &v)
			mount.Type, mount.Source = oci.MountVolume, v.Name
		default:
			continue // block devices back the root filesystem
		}
		c.Mounts = append(c.Mounts, mount)
	}
	for _, p := range cfg.PublishedPorts {
		var host string
		_ = json.Unmarshal(p.HostAddress, &host)
		c.Ports = append(c.Ports, oci.Port{ContainerPort: p.ContainerPort, Protocol: cli.FirstNonEmpty(p.Proto, "tcp"), HostIP: host, HostPort: p.HostPort})
	}
	started := cli.ParseTime(m.Status.StartedDate)
	c.State = oci.State{StartedAt: started}
	switch m.Status.State {
	case "running", "stopping":
		c.State.Status, c.State.Running = oci.StatusRunning, true
	case "stopped":
		c.State.Status = oci.StatusCreated
		if !started.IsZero() {
			c.State.Status = oci.StatusExited
		}
	default:
		c.State.Status = oci.StatusUnknown
	}
	return c
}

// user reads {"raw":{"userString":"app"}} or {"id":{"uid":1000,"gid":1000}}.
func user(u map[string]json.RawMessage) string {
	if raw, ok := u["raw"]; ok {
		var v struct {
			UserString string `json:"userString"`
		}
		_ = json.Unmarshal(raw, &v)
		return v.UserString
	}
	if id, ok := u["id"]; ok {
		var v struct {
			UID uint32 `json:"uid"`
			GID uint32 `json:"gid"`
		}
		if json.Unmarshal(id, &v) == nil && (v.UID != 0 || v.GID != 0) {
			return fmt.Sprintf("%d:%d", v.UID, v.GID)
		}
	}
	return ""
}
