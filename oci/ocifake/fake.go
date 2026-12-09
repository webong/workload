// Package ocifake is an in-memory engine that implements the whole oci contract, for
// conformance tests and for tests of code built on the library. It never contacts a real
// engine. Faults (failures, lost create responses, blocked operations) are injected per
// operation.
package ocifake

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/webong/workload/oci"
)

// AllCapabilities is what a default fake declares.
var AllCapabilities = []oci.Capability{
	oci.CapImagePull, oci.CapImageBuild, oci.CapContainer, oci.CapLogs, oci.CapExec,
	oci.CapPortPublish, oci.CapMountBind, oci.CapMountVolume, oci.CapMountTmpfs, oci.CapDevices,
	oci.CapMemoryLimit, oci.CapCPULimit, oci.CapPIDsLimit, oci.CapNetworkNone, oci.CapNetworkNamed,
	oci.CapReadOnlyRootFS, oci.CapNoNewPrivileges, oci.CapSecretEnv,
	oci.CapNetwork, oci.CapVolume, oci.CapStats, oci.CapEvents,
}

// DefaultEnforcement is what a default fake reports: what a namespaced container runtime
// with cgroup limits enforces, and not child-process denial, port or proxy egress filtering,
// or the time, file and write bounds.
func DefaultEnforcement() map[string]oci.Enforcement {
	e := map[string]oci.Enforcement{}
	for _, c := range []string{"filesystem", "network.none", "network.open", "devices", "environment",
		"resources.memoryBytes", "resources.milliCpu", "resources.pids", "lifecycle.fresh", "lifecycle.workspace"} {
		e[c] = oci.Enforcement{Enforced: true}
	}
	for _, c := range []string{"process", "network.ports", "network.proxy", "resources.cpuTimeMs",
		"resources.wallTimeMs", "resources.openFiles", "resources.writeBytes"} {
		e[c] = oci.Enforcement{Reason: "unsupported"}
	}
	return e
}

// Config shapes a fake.
type Config struct {
	Unavailable  bool
	Boundary     string // default "container"
	Capabilities []oci.Capability
	Enforcement  map[string]oci.Enforcement
	// Images present before any pull. Pull adds to it; Create requires the image.
	Images []string
	// Secrets resolves a secret reference. Unknown references fail the create.
	Secrets func(ctx context.Context, ref string) (string, error)
	// Exec answers exec calls.
	Exec func(id string, command []string) (exitCode int, stdout, stderr []byte)
	Now  func() time.Time
	// PublishContainerPorts publishes a port with no host port on the same host port, so a
	// test can serve the endpoint itself.
	PublishContainerPorts bool
}

// Engine is the fake. Its zero value is not usable; call New.
type Engine struct {
	mu         sync.Mutex
	cfg        Config
	images     map[string]bool
	containers map[string]*entry
	order      []string
	networks   map[string]bool
	volumes    map[string]bool
	events     []event
	seq        int
	created    int
	calls      []oci.Operation
	failures   map[oci.Operation]error
	loseCreate bool
	holds      map[oci.Operation]chan struct{}
	stopKeeps  bool
}

type event struct {
	oci.Event
	labels map[string]string
}

// record appends an event of x. The caller holds e.mu.
func (e *Engine) record(x *entry, action string) {
	e.events = append(e.events, event{Event: oci.Event{ID: x.c.ID, Name: x.c.Name, Action: action, Raw: action, Time: e.cfg.Now()}, labels: x.c.Labels})
}

type entry struct {
	c    oci.Container
	spec oci.ContainerSpec
	logs []byte
}

// New returns a fake.
func New(cfg Config) *Engine {
	if cfg.Boundary == "" {
		cfg.Boundary = "container"
	}
	if cfg.Capabilities == nil {
		cfg.Capabilities = slices.Clone(AllCapabilities)
	}
	if cfg.Enforcement == nil {
		cfg.Enforcement = DefaultEnforcement()
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	e := &Engine{cfg: cfg, images: map[string]bool{}, containers: map[string]*entry{}, networks: map[string]bool{},
		volumes: map[string]bool{}, failures: map[oci.Operation]error{}, holds: map[oci.Operation]chan struct{}{}}
	for _, i := range cfg.Images {
		e.images[i] = true
	}
	return e
}

// Fail makes every later call of op return err; a nil err clears it.
func (e *Engine) Fail(op oci.Operation, err error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if err == nil {
		delete(e.failures, op)
	} else {
		e.failures[op] = err
	}
}

// LoseCreateResponse makes Create create the container and then return an error, as when
// an engine's response is lost.
func (e *Engine) LoseCreateResponse(lose bool) { e.mu.Lock(); e.loseCreate = lose; e.mu.Unlock() }

// IgnoreStop makes Stop return success without stopping, so callers must confirm.
func (e *Engine) IgnoreStop(ignore bool) { e.mu.Lock(); e.stopKeeps = ignore; e.mu.Unlock() }

// Hold blocks every later call of op until release is called or the call's context ends.
func (e *Engine) Hold(op oci.Operation) (release func()) {
	ch := make(chan struct{})
	e.mu.Lock()
	e.holds[op] = ch
	e.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			e.mu.Lock()
			if e.holds[op] == ch {
				delete(e.holds, op)
			}
			e.mu.Unlock()
			close(ch)
		})
	}
}

// Created returns how many containers were ever created.
func (e *Engine) Created() int { e.mu.Lock(); defer e.mu.Unlock(); return e.created }

// Calls returns the operations called so far, in order.
func (e *Engine) Calls() []oci.Operation {
	e.mu.Lock()
	defer e.mu.Unlock()
	return slices.Clone(e.calls)
}

// IDs returns the current containers' IDs in creation order.
func (e *Engine) IDs() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return slices.Clone(e.order)
}

// Mutate changes a container's observed state or configuration, as an outside actor would.
func (e *Engine) Mutate(id string, fn func(*oci.Container)) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if x := e.containers[id]; x != nil {
		fn(&x.c)
	}
}

// Exit marks a running container as exited with code.
func (e *Engine) Exit(id string, code int) {
	e.Mutate(id, func(c *oci.Container) {
		c.State = oci.State{Status: oci.StatusExited, ExitCode: code, StartedAt: c.State.StartedAt, FinishedAt: e.cfg.Now()}
	})
}

// Delete removes a container behind the caller's back.
func (e *Engine) Delete(id string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.drop(id)
}

// AppendLog adds output to a container's log.
func (e *Engine) AppendLog(id string, data []byte) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if x := e.containers[id]; x != nil {
		x.logs = append(x.logs, data...)
	}
}

func (e *Engine) drop(id string) {
	delete(e.containers, id)
	e.order = slices.DeleteFunc(e.order, func(s string) bool { return s == id })
}

// enter records the call, applies holds and failures, and checks the context.
func (e *Engine) enter(ctx context.Context, op oci.Operation) error {
	e.mu.Lock()
	e.calls = append(e.calls, op)
	hold := e.holds[op]
	e.mu.Unlock()
	if hold != nil {
		select {
		case <-hold:
		case <-ctx.Done():
			return oci.Canceled(op, ctx.Err())
		}
	}
	if err := ctx.Err(); err != nil {
		return oci.Canceled(op, err)
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.cfg.Unavailable && op != oci.OpObserve {
		return &oci.Error{Code: oci.CodeUnavailable, Op: op, Msg: "engine is unavailable"}
	}
	if err := e.failures[op]; err != nil {
		return err
	}
	return nil
}

func (e *Engine) find(ref string) *entry {
	if x := e.containers[ref]; x != nil {
		return x
	}
	for _, id := range e.order {
		if e.containers[id].c.Name == ref {
			return e.containers[id]
		}
	}
	return nil
}

// Observe implements oci.Engine.
func (e *Engine) Observe(ctx context.Context, r oci.ObserveRequest) (oci.Observation, error) {
	if err := e.enter(ctx, oci.OpObserve); err != nil {
		return oci.Observation{}, err
	}
	if err := r.Validate(); err != nil {
		return oci.Observation{}, err
	}
	return e.observation(), nil
}

func (e *Engine) observation() oci.Observation {
	obs := oci.Observation{Version: oci.Version, Engine: "fake", EngineVersion: "1.0.0", OS: "linux", Arch: "amd64", ObservedAt: e.cfg.Now()}
	if e.cfg.Unavailable {
		obs.Capabilities = []oci.Capability{}
		obs.Error = "engine is unavailable"
		return obs
	}
	obs.Available = true
	obs.Boundary = e.cfg.Boundary
	obs.Capabilities = slices.Clone(e.cfg.Capabilities)
	obs.Enforcement = maps.Clone(e.cfg.Enforcement)
	return obs
}

func (e *Engine) has(c oci.Capability) bool { return slices.Contains(e.cfg.Capabilities, c) }

// Pull implements oci.Engine.
func (e *Engine) Pull(ctx context.Context, r oci.PullRequest) (oci.PullResult, error) {
	if err := r.Validate(); err != nil {
		return oci.PullResult{}, err
	}
	if err := e.enter(ctx, oci.OpPull); err != nil {
		return oci.PullResult{}, err
	}
	if !e.has(oci.CapImagePull) {
		return oci.PullResult{}, oci.Unsupported(oci.OpPull, "pull")
	}
	e.mu.Lock()
	e.images[r.Image] = true
	e.mu.Unlock()
	return oci.PullResult{Version: oci.Version, Image: r.Image, ID: "sha256:" + oci.EnvDigest(r.Image)}, nil
}

// Build implements oci.Engine.
func (e *Engine) Build(ctx context.Context, r oci.BuildRequest) (oci.BuildResult, error) {
	if err := r.Validate(); err != nil {
		return oci.BuildResult{}, err
	}
	if err := e.enter(ctx, oci.OpBuild); err != nil {
		return oci.BuildResult{}, err
	}
	if !e.has(oci.CapImageBuild) {
		return oci.BuildResult{}, oci.Unsupported(oci.OpBuild, "build")
	}
	e.mu.Lock()
	e.images[r.Tag] = true
	e.mu.Unlock()
	return oci.BuildResult{Version: oci.Version, Image: r.Tag, ID: "sha256:" + oci.EnvDigest(r.Tag+r.Context)}, nil
}

// Create implements oci.Engine.
func (e *Engine) Create(ctx context.Context, r oci.CreateRequest) (oci.CreateResult, error) {
	if err := r.Validate(); err != nil {
		return oci.CreateResult{}, err
	}
	if err := e.enter(ctx, oci.OpCreate); err != nil {
		return oci.CreateResult{}, err
	}
	if err := oci.CheckSupported(e.observation(), r.Spec); err != nil {
		return oci.CreateResult{}, err
	}
	s := r.Spec
	digests := map[string]string{}
	for _, v := range s.Environment {
		digests[v.Name] = oci.EnvDigest(v.Value)
	}
	for _, ref := range s.Secrets {
		if e.cfg.Secrets == nil {
			return oci.CreateResult{}, oci.Unsupported(oci.OpCreate, "no secret resolver is configured")
		}
		value, err := e.cfg.Secrets(ctx, ref.Ref)
		if err != nil {
			return oci.CreateResult{}, &oci.Error{Code: oci.CodeFailed, Op: oci.OpCreate, Field: "secrets", Msg: "secret reference could not be resolved"}
		}
		digests[ref.Name] = oci.EnvDigest(value)
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.find(s.Name) != nil {
		return oci.CreateResult{}, oci.Errorf(oci.CodeConflict, oci.OpCreate, "a container with that name exists")
	}
	if !e.images[s.Image] {
		if !e.has(oci.CapImagePull) {
			return oci.CreateResult{}, oci.Errorf(oci.CodeNotFound, oci.OpCreate, "image is not present")
		}
		e.images[s.Image] = true
	}
	for _, m := range s.Mounts {
		if m.Type == oci.MountVolume {
			e.volumes[m.Source] = true
		}
	}
	e.seq++
	e.created++
	id := fmt.Sprintf("%064x", e.seq)
	ports := make([]oci.Port, 0, len(s.Ports))
	for i, p := range s.Ports {
		if p.Protocol == "" {
			p.Protocol = "tcp"
		}
		if p.HostIP == "" {
			p.HostIP = "0.0.0.0"
		}
		if p.HostPort == 0 && e.cfg.PublishContainerPorts {
			p.HostPort = p.ContainerPort
		} else if p.HostPort == 0 {
			p.HostPort = 32768 + e.seq*16 + i
		}
		ports = append(ports, p)
	}
	entrypoint := slices.Clone(s.Entrypoint)
	command := slices.Clone(s.Command)
	if len(entrypoint) > 1 {
		command = append(entrypoint[1:], command...)
		entrypoint = entrypoint[:1]
	}
	network := s.Network
	if network == "" {
		network = "default"
	}
	e.containers[id] = &entry{spec: s, c: oci.Container{
		ID: id, Name: s.Name, Image: s.Image, ImageID: "sha256:" + oci.EnvDigest(s.Image), Labels: maps.Clone(s.Labels),
		Entrypoint: entrypoint, Command: command, EnvDigests: digests, WorkingDir: s.WorkingDir, User: s.User,
		Network: network, ReadOnly: s.ReadOnly, Resources: s.Resources, Mounts: slices.Clone(s.Mounts),
		Devices: slices.Clone(s.Devices), Ports: ports, State: oci.State{Status: oci.StatusCreated},
	}}
	e.order = append(e.order, id)
	e.record(e.containers[id], oci.EventCreate)
	if e.loseCreate {
		return oci.CreateResult{}, oci.Errorf(oci.CodeFailed, oci.OpCreate, "engine response was lost")
	}
	return oci.CreateResult{Version: oci.Version, ID: id}, nil
}

// Start implements oci.Engine.
func (e *Engine) Start(ctx context.Context, r oci.StartRequest) (oci.StartResult, error) {
	if err := r.Validate(); err != nil {
		return oci.StartResult{}, err
	}
	if err := e.enter(ctx, oci.OpStart); err != nil {
		return oci.StartResult{}, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	x := e.find(r.ID)
	if x == nil {
		return oci.StartResult{}, oci.Errorf(oci.CodeNotFound, oci.OpStart, "no such container")
	}
	if !x.c.State.Running {
		e.seq++
		x.c.State = oci.State{Status: oci.StatusRunning, Running: true, PID: 1000 + e.seq, StartedAt: e.cfg.Now()}
		e.record(x, oci.EventStart)
	}
	return oci.StartResult{Version: oci.Version, ID: x.c.ID}, nil
}

// Stop implements oci.Engine.
func (e *Engine) Stop(ctx context.Context, r oci.StopRequest) (oci.StopResult, error) {
	if err := r.Validate(); err != nil {
		return oci.StopResult{}, err
	}
	if err := e.enter(ctx, oci.OpStop); err != nil {
		return oci.StopResult{}, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	x := e.find(r.ID)
	if x == nil {
		return oci.StopResult{Version: oci.Version, ID: r.ID, Stopped: true, Absent: true}, nil
	}
	if x.c.State.Running && !e.stopKeeps {
		x.c.State = oci.State{Status: oci.StatusExited, ExitCode: 0, StartedAt: x.c.State.StartedAt, FinishedAt: e.cfg.Now()}
		e.record(x, oci.EventExit)
		e.events[len(e.events)-1].ExitCode = new(int)
		e.record(x, oci.EventStop)
	}
	return oci.StopResult{Version: oci.Version, ID: x.c.ID, Stopped: !x.c.State.Running}, nil
}

// Remove implements oci.Engine.
func (e *Engine) Remove(ctx context.Context, r oci.RemoveRequest) (oci.RemoveResult, error) {
	if err := r.Validate(); err != nil {
		return oci.RemoveResult{}, err
	}
	if err := e.enter(ctx, oci.OpRemove); err != nil {
		return oci.RemoveResult{}, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	x := e.find(r.ID)
	if x == nil {
		return oci.RemoveResult{Version: oci.Version, ID: r.ID, AlreadyAbsent: true}, nil
	}
	if x.c.State.Running && !r.Force {
		return oci.RemoveResult{}, oci.Errorf(oci.CodeConflict, oci.OpRemove, "container is running")
	}
	e.drop(x.c.ID)
	e.record(x, oci.EventDestroy)
	return oci.RemoveResult{Version: oci.Version, ID: x.c.ID}, nil
}

func clone(c oci.Container) oci.Container {
	c.Labels = maps.Clone(c.Labels)
	c.EnvDigests = maps.Clone(c.EnvDigests)
	c.Entrypoint = slices.Clone(c.Entrypoint)
	c.Command = slices.Clone(c.Command)
	c.Mounts = slices.Clone(c.Mounts)
	c.Devices = slices.Clone(c.Devices)
	c.Ports = slices.Clone(c.Ports)
	return c
}

// Inspect implements oci.Engine.
func (e *Engine) Inspect(ctx context.Context, r oci.InspectRequest) (oci.InspectResult, error) {
	if err := r.Validate(); err != nil {
		return oci.InspectResult{}, err
	}
	if err := e.enter(ctx, oci.OpInspect); err != nil {
		return oci.InspectResult{}, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	x := e.find(r.ID)
	if x == nil {
		return oci.InspectResult{}, oci.Errorf(oci.CodeNotFound, oci.OpInspect, "no such container")
	}
	return oci.InspectResult{Version: oci.Version, Container: clone(x.c)}, nil
}

// List implements oci.Engine.
func (e *Engine) List(ctx context.Context, r oci.ListRequest) (oci.ListResult, error) {
	if err := r.Validate(); err != nil {
		return oci.ListResult{}, err
	}
	if err := e.enter(ctx, oci.OpList); err != nil {
		return oci.ListResult{}, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	out := oci.ListResult{Version: oci.Version, Containers: []oci.Container{}}
	for _, id := range e.order {
		c := e.containers[id].c
		if r.Name != "" && c.Name != r.Name {
			continue
		}
		if !hasLabels(c.Labels, r.Labels) {
			continue
		}
		out.Containers = append(out.Containers, clone(c))
	}
	return out, nil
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
	if err := e.enter(ctx, oci.OpLogs); err != nil {
		return oci.LogsResult{}, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	x := e.find(r.ID)
	if x == nil {
		return oci.LogsResult{}, oci.Errorf(oci.CodeNotFound, oci.OpLogs, "no such container")
	}
	data := tailLines(x.logs, r.Tail)
	truncated := false
	if len(data) > r.MaxBytes {
		data, truncated = data[len(data)-r.MaxBytes:], true
	}
	return oci.LogsResult{Version: oci.Version, Data: slices.Clone(data), Truncated: truncated}, nil
}

func tailLines(b []byte, n int) []byte {
	count := 0
	for i := len(b) - 1; i >= 0; i-- {
		if b[i] == '\n' && i != len(b)-1 {
			count++
			if count == n {
				return b[i+1:]
			}
		}
	}
	return b
}

// Exec implements oci.Engine.
func (e *Engine) Exec(ctx context.Context, r oci.ExecRequest) (oci.ExecResult, error) {
	if err := r.Validate(); err != nil {
		return oci.ExecResult{}, err
	}
	r = r.Normalize()
	if err := e.enter(ctx, oci.OpExec); err != nil {
		return oci.ExecResult{}, err
	}
	if !e.has(oci.CapExec) {
		return oci.ExecResult{}, oci.Unsupported(oci.OpExec, "exec")
	}
	e.mu.Lock()
	x := e.find(r.ID)
	running := x != nil && x.c.State.Running
	id := ""
	if x != nil {
		id = x.c.ID
	}
	e.mu.Unlock()
	if x == nil {
		return oci.ExecResult{}, oci.Errorf(oci.CodeNotFound, oci.OpExec, "no such container")
	}
	if !running {
		return oci.ExecResult{}, oci.Errorf(oci.CodeConflict, oci.OpExec, "container is not running")
	}
	code, stdout, stderr := 0, []byte{}, []byte{}
	if e.cfg.Exec != nil {
		code, stdout, stderr = e.cfg.Exec(id, r.Command)
	}
	truncated := false
	if len(stdout) > r.MaxBytes {
		stdout, truncated = stdout[:r.MaxBytes], true
	}
	if len(stderr) > r.MaxBytes {
		stderr, truncated = stderr[:r.MaxBytes], true
	}
	return oci.ExecResult{Version: oci.Version, ExitCode: code, Stdout: stdout, Stderr: stderr, Truncated: truncated}, nil
}

// EnsureNetwork implements oci.NetworkEngine.
func (e *Engine) EnsureNetwork(ctx context.Context, r oci.NetworkRequest) (oci.NetworkResult, error) {
	if err := r.Validate(oci.OpEnsureNetwork); err != nil {
		return oci.NetworkResult{}, err
	}
	if err := e.enter(ctx, oci.OpEnsureNetwork); err != nil {
		return oci.NetworkResult{}, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	created := !e.networks[r.Name]
	e.networks[r.Name] = true
	return oci.NetworkResult{Version: oci.Version, Name: r.Name, Created: created}, nil
}

// RemoveNetwork implements oci.NetworkEngine.
func (e *Engine) RemoveNetwork(ctx context.Context, r oci.NetworkRequest) (oci.NetworkResult, error) {
	if err := r.Validate(oci.OpRemoveNetwork); err != nil {
		return oci.NetworkResult{}, err
	}
	if err := e.enter(ctx, oci.OpRemoveNetwork); err != nil {
		return oci.NetworkResult{}, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	removed := e.networks[r.Name]
	delete(e.networks, r.Name)
	return oci.NetworkResult{Version: oci.Version, Name: r.Name, Removed: removed}, nil
}

// EnsureVolume implements oci.VolumeEngine.
func (e *Engine) EnsureVolume(ctx context.Context, r oci.VolumeRequest) (oci.VolumeResult, error) {
	if err := r.Validate(oci.OpEnsureVolume); err != nil {
		return oci.VolumeResult{}, err
	}
	if err := e.enter(ctx, oci.OpEnsureVolume); err != nil {
		return oci.VolumeResult{}, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	created := !e.volumes[r.Name]
	e.volumes[r.Name] = true
	return oci.VolumeResult{Version: oci.Version, Name: r.Name, Created: created}, nil
}

// RemoveVolume implements oci.VolumeEngine.
func (e *Engine) RemoveVolume(ctx context.Context, r oci.VolumeRequest) (oci.VolumeResult, error) {
	if err := r.Validate(oci.OpRemoveVolume); err != nil {
		return oci.VolumeResult{}, err
	}
	if err := e.enter(ctx, oci.OpRemoveVolume); err != nil {
		return oci.VolumeResult{}, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	removed := e.volumes[r.Name]
	delete(e.volumes, r.Name)
	return oci.VolumeResult{Version: oci.Version, Name: r.Name, Removed: removed}, nil
}

// Stats implements oci.StatsEngine.
func (e *Engine) Stats(ctx context.Context, r oci.StatsRequest) (oci.StatsResult, error) {
	if err := r.Validate(); err != nil {
		return oci.StatsResult{}, err
	}
	if err := e.enter(ctx, oci.OpStats); err != nil {
		return oci.StatsResult{}, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	x := e.find(r.ID)
	if x == nil {
		return oci.StatsResult{}, oci.Errorf(oci.CodeNotFound, oci.OpStats, "no such container")
	}
	pids := int64(0)
	if x.c.State.Running {
		pids = 1
	}
	return oci.StatsResult{Version: oci.Version, MemoryBytes: 1 << 20, MemoryLimitBytes: x.c.Resources.MemoryBytes, PIDs: pids}, nil
}

// Events implements oci.EventsEngine.
func (e *Engine) Events(ctx context.Context, r oci.EventsRequest) (oci.EventsResult, error) {
	if err := r.Validate(); err != nil {
		return oci.EventsResult{}, err
	}
	if err := e.enter(ctx, oci.OpEvents); err != nil {
		return oci.EventsResult{}, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	r = r.Normalize()
	out := oci.EventsResult{Version: oci.Version, Events: []oci.Event{}}
	for _, ev := range e.events {
		if ev.Time.Before(r.Since) || !ev.Time.Before(r.Until) || !hasLabels(ev.labels, r.Labels) {
			continue
		}
		if len(out.Events) == r.Limit {
			out.Truncated = true
			break
		}
		out.Events = append(out.Events, ev.Event)
	}
	sort.SliceStable(out.Events, func(i, j int) bool { return out.Events[i].Time.Before(out.Events[j].Time) })
	return out, nil
}

// Core hides the optional interfaces of e and their capabilities, so the result behaves as
// an engine that supports only the core contract.
func Core(e oci.Engine) oci.Engine { return core{e} }

type core struct{ oci.Engine }

func (c core) Observe(ctx context.Context, r oci.ObserveRequest) (oci.Observation, error) {
	obs, err := c.Engine.Observe(ctx, r)
	obs.Capabilities = slices.DeleteFunc(obs.Capabilities, func(c oci.Capability) bool {
		return c == oci.CapNetwork || c == oci.CapVolume || c == oci.CapStats || c == oci.CapEvents
	})
	return obs, err
}

var (
	_ oci.Engine        = (*Engine)(nil)
	_ oci.NetworkEngine = (*Engine)(nil)
	_ oci.VolumeEngine  = (*Engine)(nil)
	_ oci.StatsEngine   = (*Engine)(nil)
	_ oci.EventsEngine  = (*Engine)(nil)
)
