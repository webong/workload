package workload

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/webong/workload/oci"
)

// The driver names of the engines other than Docker. An EngineDriver serves any of them,
// or a name the host chooses.
const (
	DriverPodman         = "podman"
	DriverAppleContainer = "apple-container"
)

// EngineDriverConfig configures an EngineDriver.
type EngineDriverConfig struct {
	// Engine runs the containers, for example a podman or applecontainer engine.
	Engine oci.Engine
	// Driver is the Spec.Driver the driver serves and the Placement.Driver definitions
	// are prepared for, such as DriverPodman.
	Driver           string
	NodeID, TargetID string
	// Network is the engine network containers join; empty is the engine's default.
	Network string
	// EnvironmentFile is a Docker-format environment file whose entries reach each
	// container as secret references. The engine must resolve them: configure its secret
	// resolver with EnvironmentFileSecrets(EnvironmentFile).
	EnvironmentFile string
	// PublishHost is the host address endpoints are published on; RouteHost, when set,
	// is the host reported for them instead.
	PublishHost, RouteHost    string
	StartTimeout, StopTimeout time.Duration
}

// EngineDriver runs assignments as containers on any oci engine. Like DockerDriver, it
// keeps assignment identity, ownership labels, adoption, readiness and confirmed stop,
// and leaves container operations to the engine, which refuses as unsupported any launch
// option it does not declare. It never branches on the engine's name.
//
// It uses DockerDriver's ownership labels and container names, so one assignment can
// never own two containers across the two; its fingerprint covers only settings that do
// not depend on the engine.
type EngineDriver struct {
	core *containerDriver
}

// NewEngineDriver returns a driver for c.Engine.
func NewEngineDriver(c EngineDriverConfig) (*EngineDriver, error) {
	if c.Engine == nil {
		return nil, fmt.Errorf("container engine is required")
	}
	if c.Driver == "" || c.NodeID == "" || c.PublishHost == "" || c.StartTimeout <= 0 || c.StopTimeout <= 0 {
		return nil, fmt.Errorf("driver name, node, publish host and positive timeouts are required")
	}
	core := &containerDriver{
		kind: "container engine " + c.Driver, driver: c.Driver, engine: c.Engine, nodeID: c.NodeID, targetID: c.TargetID,
		network: c.Network, environmentFile: c.EnvironmentFile, publishHost: c.PublishHost, routeHost: c.RouteHost,
		startTimeout: c.StartTimeout, stopTimeout: c.StopTimeout,
		fingerprint: func(s Spec, l LaunchSpec) (string, error) { return engineFingerprint(c, s, l) },
	}
	return &EngineDriver{core: core}, nil
}

// PrepareDesired removes owned containers whose assignments are no longer desired.
func (d *EngineDriver) PrepareDesired(ctx context.Context, desired map[string]Spec) error {
	return d.core.prepareDesired(ctx, desired)
}

// Start starts or adopts the assignment's container.
func (d *EngineDriver) Start(ctx context.Context, s Spec, definition Definition) (Process, error) {
	return d.core.start(ctx, s, definition)
}

// engineFingerprint binds a launch to the settings an EngineDriver applies, and to the
// environment file's contents rather than its path.
func engineFingerprint(c EngineDriverConfig, s Spec, l LaunchSpec) (string, error) {
	var content string
	if c.EnvironmentFile != "" {
		b, err := os.ReadFile(c.EnvironmentFile)
		if err != nil {
			return "", fmt.Errorf("read environment file: %w", err)
		}
		content = identityHash(string(b))
	}
	return launchFingerprint(s, l, struct {
		Driver, NodeID, TargetID, Network, PublishHost, EnvironmentHash string
	}{c.Driver, c.NodeID, c.TargetID, c.Network, c.PublishHost, content}), nil
}

// containerDriver is the implementation DockerDriver and EngineDriver share.
type containerDriver struct {
	kind, driver                                                       string // kind names the driver in errors
	engine                                                             oci.Engine
	nodeID, targetID, network, environmentFile, publishHost, routeHost string
	startTimeout, stopTimeout                                          time.Duration
	fingerprint                                                        func(Spec, LaunchSpec) (string, error)
}

func (d *containerDriver) owns(labels map[string]string) bool {
	return labels[dockerLabelNode] == runtimeLabelValue(d.nodeID) && labels[dockerLabelTarget] == runtimeLabelValue(d.targetID)
}

func (d *containerDriver) ownerLabels() map[string]string {
	return map[string]string{dockerLabelNode: runtimeLabelValue(d.nodeID), dockerLabelTarget: runtimeLabelValue(d.targetID)}
}

func (d *containerDriver) prepareDesired(ctx context.Context, desired map[string]Spec) error {
	listed, err := d.engine.List(ctx, oci.ListRequest{Labels: d.ownerLabels()})
	if err != nil {
		return err
	}
	for _, c := range listed.Containers {
		if !d.owns(c.Labels) {
			continue
		}
		if _, ok := desired[c.Labels[dockerLabelInstance]]; ok {
			continue
		} // Start verifies revision and launch before adoption.
		if _, err := d.engine.Remove(ctx, oci.RemoveRequest{ID: c.ID, Force: true}); err != nil {
			return fmt.Errorf("remove stale container %s: %w", c.ID, err)
		}
	}
	return nil
}

// containerSpec is the portable launch of one assignment.
func (d *containerDriver) containerSpec(s Spec, name, fingerprint string, l LaunchSpec) (oci.ContainerSpec, error) {
	spec := oci.ContainerSpec{
		Name: name, Image: l.Image, Entrypoint: []string{l.Executable}, Command: append([]string(nil), l.Arguments...),
		WorkingDir: l.WorkingDirectory, Network: d.network,
		Resources: oci.Resources{MemoryBytes: l.Limits.MemoryBytes, MilliCPU: l.Limits.MilliCPU, PIDs: l.Limits.PIDs},
		Labels: map[string]string{
			dockerLabelType: runtimeLabelValue(s.Type), dockerLabelServer: runtimeLabelValue(s.ID),
			dockerLabelInstance: s.AssignmentID, dockerLabelNode: runtimeLabelValue(d.nodeID),
			dockerLabelTarget: runtimeLabelValue(d.targetID), dockerLabelFingerprint: fingerprint,
		},
	}
	declared := map[string]bool{}
	for _, v := range l.Environment {
		k, value, _ := strings.Cut(v, "=")
		spec.Environment = append(spec.Environment, oci.EnvVar{Name: k, Value: value})
		declared[k] = true
	}
	if d.environmentFile != "" {
		names, err := readEnvironmentFileNames(d.environmentFile)
		if err != nil {
			return oci.ContainerSpec{}, err
		}
		for _, k := range names {
			if !declared[k] { // a launch entry overrides the file, as with docker --env-file
				spec.Secrets = append(spec.Secrets, oci.SecretRef{Name: k, Ref: environmentFileRef + k})
			}
		}
	}
	for _, e := range l.endpoints() {
		spec.Ports = append(spec.Ports, oci.Port{ContainerPort: e.Port, HostIP: d.publishHost})
	}
	if err := (oci.CreateRequest{Spec: spec}).Validate(); err != nil {
		return oci.ContainerSpec{}, fmt.Errorf("%s launch: %w", d.kind, err)
	}
	return spec, nil
}

func (d *containerDriver) start(ctx context.Context, s Spec, definition Definition) (Process, error) {
	id := s.AssignmentID
	ctx, cancel := context.WithTimeout(ctx, d.startTimeout)
	defer cancel()
	if err := s.Validate(); err != nil {
		return nil, err
	}
	if s.Driver != d.driver {
		return nil, fmt.Errorf("%s cannot run driver %q", d.kind, s.Driver)
	}
	launch, err := definition.Prepare(ctx, s, Placement{Driver: d.driver, BindHost: "0.0.0.0"})
	if err != nil {
		return nil, err
	}
	if err = launch.validate(true); err != nil {
		return nil, err
	}
	// The environment file contents, not merely its path, participate in identity.
	fingerprint, err := d.fingerprint(s, launch)
	if err != nil {
		return nil, err
	}
	name := runtimeResourceName(identityKey(d.nodeID, d.targetID, id))
	spec, err := d.containerSpec(s, name, fingerprint, launch)
	if err != nil {
		return nil, err
	}
	existing, err := d.engine.List(ctx, oci.ListRequest{Name: name})
	if err != nil {
		return nil, err
	}
	var current *oci.Container
	if len(existing.Containers) > 1 {
		return nil, fmt.Errorf("multiple containers match assignment")
	}
	if len(existing.Containers) == 1 {
		c := existing.Containers[0]
		if c.Name != name || !d.owns(c.Labels) || c.Labels[dockerLabelInstance] != id {
			return nil, fmt.Errorf("container ownership conflict for %s", id)
		}
		if c.Labels[dockerLabelFingerprint] == fingerprint && c.State.Running && c.Matches(spec) {
			current = &c
		} else if _, err = d.engine.Remove(ctx, oci.RemoveRequest{ID: c.ID, Force: true}); err != nil {
			return nil, fmt.Errorf("replace stale container: %w", err)
		}
	}
	if current == nil {
		created, err := d.engine.Create(ctx, oci.CreateRequest{Version: oci.Version, Spec: spec})
		if err != nil {
			if code := oci.CodeOf(err); code == oci.CodeInvalid || code == oci.CodeUnsupported {
				return nil, err // refused before anything was created
			}
			return d.pending(name, id, fingerprint), err
		}
		if _, err = d.engine.Start(ctx, oci.StartRequest{ID: created.ID}); err != nil {
			return d.pending(name, id, fingerprint), err
		}
		inspected, err := d.engine.Inspect(ctx, oci.InspectRequest{ID: created.ID})
		if err != nil {
			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), d.stopTimeout)
			_, cleanupErr := d.engine.Remove(cleanupCtx, oci.RemoveRequest{ID: created.ID, Force: true})
			cleanupCancel()
			if cleanupErr != nil {
				return d.pending(name, id, fingerprint), errors.Join(err, cleanupErr)
			}
			return nil, err
		}
		c := inspected.Container
		if c.ID != created.ID || !d.owns(c.Labels) || c.Labels[dockerLabelFingerprint] != fingerprint {
			return d.pending(name, id, fingerprint), fmt.Errorf("created container identity does not match launch")
		}
		current = &c
	}
	endpoints := []Endpoint{}
	for _, e := range launch.endpoints() {
		var bindings []oci.Port
		for _, p := range current.Ports {
			if p.ContainerPort == e.Port && (p.Protocol == "" || p.Protocol == "tcp") {
				bindings = append(bindings, p)
			}
		}
		if len(bindings) != 1 {
			return d.pending(name, id, fingerprint), fmt.Errorf("container %s has no unique endpoint %s", current.ID, e.Name)
		}
		if bindings[0].HostPort < 1 || bindings[0].HostPort > 65535 {
			return d.pending(name, id, fingerprint), fmt.Errorf("invalid published endpoint %s", e.Name)
		}
		endpoints = append(endpoints, Endpoint{e.Name, containerRouteHost(d.routeHost, bindings[0].HostIP), bindings[0].HostPort})
	}
	p := &containerProcess{engine: d.engine, containerID: current.ID, pid: current.State.PID, endpoints: endpoints, stopTimeout: d.stopTimeout, done: make(chan struct{})}
	if len(endpoints) > 0 {
		p.host = endpoints[0].Host
		p.port = endpoints[0].Port
	}
	go p.watch()
	if err = waitForListener(ctx, p); err != nil {
		return p, err
	} // Return ownership even on readiness failure.
	return p, nil
}

func containerRouteHost(configured, published string) string {
	if configured != "" {
		return configured
	}
	if published == "0.0.0.0" || published == "::" || published == "" {
		return "127.0.0.1"
	}
	return published
}

type containerProcess struct {
	engine            oci.Engine
	containerID, host string
	port, pid         int
	endpoints         []Endpoint
	stopTimeout       time.Duration
	done              chan struct{}
	doneOnce          sync.Once
	errMu             sync.RWMutex
	err               error
	stopMu            sync.Mutex
}

// inspect reports the container, or absent when the engine confirms it no longer exists.
// Any other failure is not evidence of absence.
func (p *containerProcess) inspect(ctx context.Context) (oci.Container, bool, error) {
	res, err := p.engine.Inspect(ctx, oci.InspectRequest{ID: p.containerID})
	if oci.IsNotFound(err) {
		return oci.Container{}, true, nil
	}
	if err != nil {
		return oci.Container{}, false, err
	}
	if res.Container.ID != p.containerID {
		return res.Container, false, fmt.Errorf("container identity changed")
	}
	return res.Container, false, nil
}
func (p *containerProcess) watch() {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-p.done:
			return
		case <-ticker.C:
		}
		ctx, cancel := context.WithTimeout(context.Background(), p.timeout())
		c, absent, err := p.inspect(ctx)
		cancel()
		// Losing the daemon connection must never make a still-running container
		// appear terminated. Stop remains retryable and the assignment stays owned.
		if err != nil {
			continue
		}
		if absent {
			p.finish(nil)
			return
		}
		if !c.State.Running {
			if c.State.ExitCode != 0 {
				p.finish(fmt.Errorf("container exited with status %d", c.State.ExitCode))
			} else {
				p.finish(nil)
			}
			return
		}
	}
}
func (p *containerProcess) timeout() time.Duration {
	if p.stopTimeout <= 0 {
		return time.Second
	}
	return p.stopTimeout
}
func (p *containerProcess) finish(err error) {
	p.doneOnce.Do(func() { p.errMu.Lock(); p.err = err; p.errMu.Unlock(); close(p.done) })
}
func (p *containerProcess) PID() int              { return p.pid }
func (p *containerProcess) Host() string          { return p.host }
func (p *containerProcess) Port() int             { return p.port }
func (p *containerProcess) Done() <-chan struct{} { return p.done }
func (p *containerProcess) Err() error            { p.errMu.RLock(); defer p.errMu.RUnlock(); return p.err }
func (p *containerProcess) Endpoints() []Endpoint { return append([]Endpoint(nil), p.endpoints...) }

// Stop closes Done only after the engine confirms the container is no longer running
// and has been removed. A failed stop or removal leaves the process owned and retryable.
func (p *containerProcess) Stop(ctx context.Context) error {
	p.stopMu.Lock()
	defer p.stopMu.Unlock()
	c, absent, err := p.inspect(ctx)
	if err != nil {
		return err
	}
	if absent {
		p.finish(nil)
		return nil
	}
	if c.State.Running {
		res, err := p.engine.Stop(ctx, oci.StopRequest{ID: p.containerID, Timeout: p.timeout()})
		if err != nil {
			return err
		}
		if !res.Stopped {
			return fmt.Errorf("container termination is unconfirmed")
		}
		if res.Absent {
			p.finish(nil)
			return nil
		}
	}
	if _, err = p.engine.Remove(ctx, oci.RemoveRequest{ID: p.containerID}); err != nil {
		return err
	}
	p.finish(nil)
	return nil
}

func (d *containerDriver) pending(name, id, fingerprint string) Process {
	return pending(func(ctx context.Context) error {
		listed, err := d.engine.List(ctx, oci.ListRequest{Name: name})
		if err != nil {
			return err
		}
		if len(listed.Containers) != 1 {
			return fmt.Errorf("container creation outcome remains unknown")
		}
		c := listed.Containers[0]
		if c.Name != name || !d.owns(c.Labels) || c.Labels[dockerLabelInstance] != id || c.Labels[dockerLabelFingerprint] != fingerprint {
			return fmt.Errorf("pending container ownership conflict")
		}
		p := &containerProcess{engine: d.engine, containerID: c.ID, stopTimeout: d.stopTimeout, done: make(chan struct{})}
		return p.Stop(ctx)
	})
}
