package workload

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"os"
	"strings"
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
// engine only performs container operations. It shares its implementation with
// EngineDriver, and keeps its own fingerprint, so containers it started earlier are
// still adopted.
type DockerDriver struct {
	config DockerDriverConfig
	core   *containerDriver
}

// The ownership labels of a workload container, shared by every container driver. Their
// values are fixed-length hashes.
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
	core := &containerDriver{
		kind: "Docker", driver: DriverDocker, engine: engine, nodeID: c.NodeID, targetID: c.TargetID, network: c.Network,
		environmentFile: c.EnvironmentFile, publishHost: c.PublishHost, routeHost: c.RouteHost,
		startTimeout: c.StartTimeout, stopTimeout: c.StopTimeout,
		fingerprint: func(s Spec, l LaunchSpec) (string, error) { return dockerFingerprint(c, s, l) },
	}
	return &DockerDriver{config: c, core: core}, nil
}

func (c DockerDriverConfig) validate() error {
	if c.Binary == "" || c.NodeID == "" || c.PublishHost == "" || c.StartTimeout <= 0 || c.StopTimeout <= 0 {
		return fmt.Errorf("Docker binary, node, publish host and positive timeouts are required")
	}
	return nil
}

// PrepareDesired removes owned containers whose assignments are no longer desired.
func (d *DockerDriver) PrepareDesired(ctx context.Context, desired map[string]Spec) error {
	return d.core.prepareDesired(ctx, desired)
}

// Start starts or adopts the assignment's container.
func (d *DockerDriver) Start(ctx context.Context, s Spec, definition Definition) (Process, error) {
	return d.core.start(ctx, s, definition)
}

// dockerContainerSpec is the portable launch of one assignment.
func dockerContainerSpec(c DockerDriverConfig, s Spec, name, fingerprint string, l LaunchSpec) (oci.ContainerSpec, error) {
	core := containerDriver{kind: "Docker", nodeID: c.NodeID, targetID: c.TargetID, network: c.Network,
		environmentFile: c.EnvironmentFile, publishHost: c.PublishHost}
	return core.containerSpec(s, name, fingerprint, l)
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

// environmentFileSecrets is the Docker engine's resolver for an environment file.
func environmentFileSecrets(path string) ocidocker.SecretResolver {
	if path == "" {
		return nil
	}
	return EnvironmentFileSecrets(path)
}

// EnvironmentFileSecrets returns the secret resolver for a driver's EnvironmentFile. It
// reads the file at create time, so its values reach the container through the engine
// CLI's environment, never its arguments. Configure an EngineDriver's engine with it,
// for example podman.Config{Secrets: workload.EnvironmentFileSecrets(path)}.
func EnvironmentFileSecrets(path string) func(ctx context.Context, ref string) (string, error) {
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
