package workload

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/webong/workload/oci"
	ocidocker "github.com/webong/workload/oci/docker"
)

type DockerDriverConfig struct {
	TargetID, Context, Binary, NodeID, Network, EnvironmentFile, PublishHost, RouteHost string
	StartTimeout, StopTimeout                                                           time.Duration
}

// DockerDriver runs assignments as Docker containers through the oci library's Docker
// engine. Assignment identity, ownership labels, leases and confirmed stop stay here; the
// engine only performs container operations.
type DockerDriver struct {
	config DockerDriverConfig
	engine oci.Engine
}

// The ownership labels of a workload container. Their values are fixed-length hashes.
const (
	dockerLabelType        = "workload.provisioning.type"
	dockerLabelServer      = "workload.provisioning.server"
	dockerLabelInstance    = "workload.provisioning.instance"
	dockerLabelNode        = "workload.provisioning.node"
	dockerLabelTarget      = "workload.provisioning.target"
	dockerLabelFingerprint = "workload.provisioning.fingerprint"
)

func NewDockerDriver(c DockerDriverConfig) (*DockerDriver, error) {
	if err := c.validate(); err != nil {
		return nil, err
	}
	engine := ocidocker.New(ocidocker.Config{Binary: c.Binary, Context: c.Context, Secrets: environmentFileSecrets(c.EnvironmentFile)})
	return newDockerDriver(c, engine)
}

func newDockerDriver(c DockerDriverConfig, engine oci.Engine) (*DockerDriver, error) {
	if err := c.validate(); err != nil {
		return nil, err
	}
	if engine == nil {
		return nil, fmt.Errorf("Docker engine is required")
	}
	return &DockerDriver{c, engine}, nil
}

func (c DockerDriverConfig) validate() error {
	if c.Binary == "" || c.NodeID == "" || c.PublishHost == "" || c.StartTimeout <= 0 || c.StopTimeout <= 0 {
		return fmt.Errorf("Docker binary, node, publish host and positive timeouts are required")
	}
	return nil
}

func (d *DockerDriver) owns(labels map[string]string) bool {
	return labels[dockerLabelNode] == runtimeLabelValue(d.config.NodeID) && labels[dockerLabelTarget] == runtimeLabelValue(d.config.TargetID)
}

func (d *DockerDriver) ownerLabels() map[string]string {
	return map[string]string{dockerLabelNode: runtimeLabelValue(d.config.NodeID), dockerLabelTarget: runtimeLabelValue(d.config.TargetID)}
}

func (d *DockerDriver) PrepareDesired(ctx context.Context, desired map[string]Spec) error {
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

// dockerContainerSpec is the portable launch of one assignment.
func dockerContainerSpec(c DockerDriverConfig, s Spec, name, fingerprint string, l LaunchSpec) (oci.ContainerSpec, error) {
	spec := oci.ContainerSpec{
		Name: name, Image: l.Image, Entrypoint: []string{l.Executable}, Command: append([]string(nil), l.Arguments...),
		WorkingDir: l.WorkingDirectory, Network: c.Network,
		Resources: oci.Resources{MemoryBytes: l.Limits.MemoryBytes, MilliCPU: l.Limits.MilliCPU, PIDs: l.Limits.PIDs},
		Labels: map[string]string{
			dockerLabelType: runtimeLabelValue(s.Type), dockerLabelServer: runtimeLabelValue(s.ID),
			dockerLabelInstance: s.AssignmentID, dockerLabelNode: runtimeLabelValue(c.NodeID),
			dockerLabelTarget: runtimeLabelValue(c.TargetID), dockerLabelFingerprint: fingerprint,
		},
	}
	declared := map[string]bool{}
	for _, v := range l.Environment {
		k, value, _ := strings.Cut(v, "=")
		spec.Environment = append(spec.Environment, oci.EnvVar{Name: k, Value: value})
		declared[k] = true
	}
	if c.EnvironmentFile != "" {
		names, err := readEnvironmentFileNames(c.EnvironmentFile)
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
		spec.Ports = append(spec.Ports, oci.Port{ContainerPort: e.Port, HostIP: c.PublishHost})
	}
	if err := (oci.CreateRequest{Spec: spec}).Validate(); err != nil {
		return oci.ContainerSpec{}, fmt.Errorf("Docker launch: %w", err)
	}
	return spec, nil
}

func (d *DockerDriver) Start(ctx context.Context, s Spec, definition Definition) (Process, error) {
	id := s.AssignmentID
	ctx, cancel := context.WithTimeout(ctx, d.config.StartTimeout)
	defer cancel()
	if err := s.Validate(); err != nil {
		return nil, err
	}
	if s.Driver != DriverDocker {
		return nil, fmt.Errorf("Docker cannot run driver %q", s.Driver)
	}
	launch, err := definition.Prepare(ctx, s, Placement{Driver: DriverDocker, BindHost: "0.0.0.0"})
	if err != nil {
		return nil, err
	}
	if err = launch.validate(true); err != nil {
		return nil, err
	}
	// The environment file contents, not merely its path, participate in identity.
	fingerprint, err := dockerFingerprint(d.config, s, launch)
	if err != nil {
		return nil, err
	}
	name := runtimeResourceName(identityKey(d.config.NodeID, d.config.TargetID, id))
	spec, err := dockerContainerSpec(d.config, s, name, fingerprint, launch)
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
			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), d.config.StopTimeout)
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
		endpoints = append(endpoints, Endpoint{e.Name, dockerRouteHost(d.config.RouteHost, bindings[0].HostIP), bindings[0].HostPort})
	}
	p := &dockerProcess{engine: d.engine, containerID: current.ID, pid: current.State.PID, endpoints: endpoints, stopTimeout: d.config.StopTimeout, done: make(chan struct{})}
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

func dockerRouteHost(configured, published string) string {
	if configured != "" {
		return configured
	}
	if published == "0.0.0.0" || published == "::" || published == "" {
		return "127.0.0.1"
	}
	return published
}

type dockerProcess struct {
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
func (p *dockerProcess) inspect(ctx context.Context) (oci.Container, bool, error) {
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
func (p *dockerProcess) watch() {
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
func (p *dockerProcess) timeout() time.Duration {
	if p.stopTimeout <= 0 {
		return time.Second
	}
	return p.stopTimeout
}
func (p *dockerProcess) finish(err error) {
	p.doneOnce.Do(func() { p.errMu.Lock(); p.err = err; p.errMu.Unlock(); close(p.done) })
}
func (p *dockerProcess) PID() int              { return p.pid }
func (p *dockerProcess) Host() string          { return p.host }
func (p *dockerProcess) Port() int             { return p.port }
func (p *dockerProcess) Done() <-chan struct{} { return p.done }
func (p *dockerProcess) Err() error            { p.errMu.RLock(); defer p.errMu.RUnlock(); return p.err }
func (p *dockerProcess) Endpoints() []Endpoint { return append([]Endpoint(nil), p.endpoints...) }

// Stop closes Done only after the engine confirms the container is no longer running
// and has been removed. A failed stop or removal leaves the process owned and retryable.
func (p *dockerProcess) Stop(ctx context.Context) error {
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

func (d *DockerDriver) pending(name, id, fingerprint string) Process {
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
		p := &dockerProcess{engine: d.engine, containerID: c.ID, stopTimeout: d.config.StopTimeout, done: make(chan struct{})}
		return p.Stop(ctx)
	})
}

// environmentFileRef prefixes the secret references that name entries of
// DockerDriverConfig.EnvironmentFile. The engine resolves them at create time, so the
// file's values reach the container without appearing in Docker's arguments.
const environmentFileRef = "workload-envfile:"

// readEnvironmentFileNames returns the names a Docker environment file sets, in order.
// It follows Docker's format: one NAME=value per line, blank lines and lines starting
// with # ignored, and a bare NAME taken from this process's environment when set.
func readEnvironmentFileNames(path string) ([]string, error) {
	entries, err := readEnvironmentFile(path)
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, e.name)
	}
	return names, nil
}

type envFileEntry struct{ name, value string }

func readEnvironmentFile(path string) ([]envFileEntry, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read Docker environment file: %w", err)
	}
	var entries []envFileEntry
	seen := map[string]int{}
	scanner := bufio.NewScanner(bytes.NewReader(b))
	scanner.Buffer(make([]byte, 64<<10), 1<<20)
	for line := 1; scanner.Scan(); line++ {
		text := strings.TrimLeft(scanner.Text(), " \t")
		if text == "" || strings.HasPrefix(text, "#") {
			continue
		}
		name, value, hasValue := strings.Cut(text, "=")
		if !validEnvironmentName(name) {
			return nil, fmt.Errorf("Docker environment file line %d has an invalid name", line)
		}
		if !hasValue {
			v, ok := os.LookupEnv(name)
			if !ok {
				continue
			}
			value = v
		}
		if i, ok := seen[name]; ok {
			entries[i].value = value // the last entry wins
			continue
		}
		seen[name] = len(entries)
		entries = append(entries, envFileEntry{name, value})
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("read Docker environment file: %w", err)
	}
	return entries, nil
}

func validEnvironmentName(name string) bool {
	if name == "" {
		return false
	}
	for i, r := range name {
		if r == '_' || (r >= 'A' && r <= 'Z') || (r >= 'a' && r <= 'z') || (i > 0 && r >= '0' && r <= '9') {
			continue
		}
		return false
	}
	return true
}

// environmentFileSecrets resolves environment-file references by reading the file at
// create time.
func environmentFileSecrets(path string) ocidocker.SecretResolver {
	if path == "" {
		return nil
	}
	return func(_ context.Context, ref string) (string, error) {
		name, ok := strings.CutPrefix(ref, environmentFileRef)
		if !ok {
			return "", fmt.Errorf("unknown secret reference")
		}
		entries, err := readEnvironmentFile(path)
		if err != nil {
			return "", err
		}
		for _, e := range entries {
			if e.name == name {
				return e.value, nil
			}
		}
		return "", fmt.Errorf("environment file no longer sets the entry")
	}
}
