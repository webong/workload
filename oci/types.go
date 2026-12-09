package oci

import "time"

// Capability is one feature an engine declares in its Observation.
type Capability string

// The capabilities. Core operations are always present on the Engine interface, but an
// engine that cannot perform one omits its capability and returns CodeUnsupported.
const (
	CapImagePull  Capability = "image.pull"
	CapImageBuild Capability = "image.build"
	CapContainer  Capability = "container.lifecycle" // create, start, stop, remove, inspect, list
	CapLogs       Capability = "container.logs"
	CapExec       Capability = "container.exec"
	// CapExecTerminate: when an exec's timeout or context ends while its command runs,
	// the engine terminates the command inside the container and confirms that none of
	// its processes remain (see ErrExecTerminated).
	CapExecTerminate   Capability = "container.exec.terminate"
	CapPortPublish     Capability = "port.publish"
	CapMountBind       Capability = "mount.bind"
	CapMountVolume     Capability = "mount.volume"
	CapMountTmpfs      Capability = "mount.tmpfs"
	CapDevices         Capability = "devices"
	CapMemoryLimit     Capability = "resources.memory"
	CapCPULimit        Capability = "resources.cpu"
	CapPIDsLimit       Capability = "resources.pids"
	CapNetworkNone     Capability = "network.none"
	CapNetworkNamed    Capability = "network.named"
	CapReadOnlyRootFS  Capability = "rootfs.readonly"
	CapNoNewPrivileges Capability = "process.no-new-privileges"
	CapSecretEnv       Capability = "secret.env"
	// Optional operation groups, each with its own interface.
	CapNetwork Capability = "network"
	CapVolume  Capability = "volume"
	CapStats   Capability = "stats"
	CapEvents  Capability = "events"
)

// Enforcement is whether an engine enforces one sandbox class here, and why not. Classes
// are named like "network.none" or "resources.memoryBytes", and a reason is
// "unsupported" or "permission"; the names follow Ext's sandbox contract
// (github.com/webong/ext/src/cto/sandbox) without depending on it.
type Enforcement struct {
	Enforced bool   `json:"enforced"`
	Reason   string `json:"reason,omitempty"`
}

// ObserveRequest asks an engine to describe itself.
type ObserveRequest struct {
	Version string `json:"version,omitempty"`
}

// Observation is the normalized description of one engine on this host.
type Observation struct {
	Version   string `json:"version"`
	Available bool   `json:"available"`
	// Engine is informational. Shared code must not branch on it.
	Engine        string `json:"engine"`
	EngineVersion string `json:"engineVersion,omitempty"`
	OS            string `json:"os,omitempty"`
	Arch          string `json:"arch,omitempty"`
	Rootless      bool   `json:"rootless,omitempty"`
	// Boundary is the isolation the engine actually provides to its containers, as a
	// sandbox boundary level: "container", or "kernel" for a userspace or guest kernel.
	Boundary     string                 `json:"boundary,omitempty"`
	Capabilities []Capability           `json:"capabilities"`
	Enforcement  map[string]Enforcement `json:"enforcement,omitempty"`
	Limitations  []string               `json:"limitations,omitempty"`
	Error        string                 `json:"error,omitempty"`
	ObservedAt   time.Time              `json:"observedAt"`
}

// Has reports whether the observation declares every capability.
func (o Observation) Has(caps ...Capability) bool {
	for _, want := range caps {
		found := false
		for _, have := range o.Capabilities {
			if have == want {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

// PullRequest pulls an image.
type PullRequest struct {
	Version  string `json:"version,omitempty"`
	Image    string `json:"image"`
	Platform string `json:"platform,omitempty"`
}

// PullResult is the pulled image.
type PullResult struct {
	Version string `json:"version"`
	Image   string `json:"image"`
	ID      string `json:"id,omitempty"`
}

// BuildRequest builds an image from a local context directory.
type BuildRequest struct {
	Version  string            `json:"version,omitempty"`
	Tag      string            `json:"tag"`
	Context  string            `json:"context"`
	File     string            `json:"file,omitempty"`
	Target   string            `json:"target,omitempty"`
	Platform string            `json:"platform,omitempty"`
	Args     map[string]string `json:"args,omitempty"`
	Labels   map[string]string `json:"labels,omitempty"`
}

// BuildResult is the built image.
type BuildResult struct {
	Version string `json:"version"`
	Image   string `json:"image"`
	ID      string `json:"id,omitempty"`
}

// ContainerSpec is the portable launch specification of one container.
type ContainerSpec struct {
	Name     string `json:"name"`
	Image    string `json:"image"`
	Platform string `json:"platform,omitempty"`
	// Entrypoint replaces the image's entrypoint when set; Command follows it.
	Entrypoint  []string          `json:"entrypoint,omitempty"`
	Command     []string          `json:"command,omitempty"`
	Environment []EnvVar          `json:"environment,omitempty"`
	Secrets     []SecretRef       `json:"secrets,omitempty"`
	WorkingDir  string            `json:"workingDir,omitempty"`
	User        string            `json:"user,omitempty"`
	Ports       []Port            `json:"ports,omitempty"`
	Mounts      []Mount           `json:"mounts,omitempty"`
	Devices     []Device          `json:"devices,omitempty"`
	Resources   Resources         `json:"resources,omitzero"`
	Network     string            `json:"network,omitempty"` // "" engine default, "none", or a named network
	ReadOnly    bool              `json:"readOnlyRootFS,omitempty"`
	Labels      map[string]string `json:"labels,omitempty"` // caller-supplied ownership labels
}

// EnvVar is one plain environment entry.
type EnvVar struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}

// SecretRef names an environment variable whose value the engine resolves from Ref at
// launch through its configured resolver. The value never appears in a request, a
// result or an engine's argument list.
type SecretRef struct {
	Name string `json:"name"`
	Ref  string `json:"ref"`
}

// Port publishes one container port. HostPort 0 lets the engine choose.
type Port struct {
	Name          string `json:"name,omitempty"`
	ContainerPort int    `json:"containerPort"`
	Protocol      string `json:"protocol,omitempty"` // "tcp" (default) or "udp"
	HostIP        string `json:"hostIp,omitempty"`
	HostPort      int    `json:"hostPort,omitempty"`
}

// The mount types.
const (
	MountBind   = "bind"
	MountVolume = "volume"
	MountTmpfs  = "tmpfs"
)

// Mount is one filesystem mount.
type Mount struct {
	Type     string `json:"type"`
	Source   string `json:"source,omitempty"` // host path for bind, volume name for volume
	Target   string `json:"target"`
	ReadOnly bool   `json:"readOnly,omitempty"`
}

// Device exposes one host device.
type Device struct {
	Source      string `json:"source"`
	Target      string `json:"target,omitempty"`
	Permissions string `json:"permissions,omitempty"` // subset of "rwm"
}

// Resources are hard ceilings. Zero leaves one unset.
type Resources struct {
	MemoryBytes int64 `json:"memoryBytes,omitempty"`
	MilliCPU    int64 `json:"milliCpu,omitempty"`
	PIDs        int64 `json:"pids,omitempty"`
}

// CreateRequest creates a container from a specification.
type CreateRequest struct {
	Version string        `json:"version,omitempty"`
	Spec    ContainerSpec `json:"spec"`
}

// CreateResult is the created container's engine identity.
type CreateResult struct {
	Version string `json:"version"`
	ID      string `json:"id"`
}

// StartRequest starts a created container.
type StartRequest struct {
	Version string `json:"version,omitempty"`
	ID      string `json:"id"`
}

// StartResult acknowledges a start.
type StartResult struct {
	Version string `json:"version"`
	ID      string `json:"id"`
}

// StopRequest stops a container, waiting up to Timeout before the engine kills it.
type StopRequest struct {
	Version string        `json:"version,omitempty"`
	ID      string        `json:"id"`
	Timeout time.Duration `json:"timeout,omitempty"`
}

// StopResult says whether termination was confirmed.
type StopResult struct {
	Version string `json:"version"`
	ID      string `json:"id"`
	// Stopped is true only when an inspection after the stop found it not running or absent.
	Stopped bool `json:"stopped"`
	Absent  bool `json:"absent,omitempty"`
}

// RemoveRequest removes a container. Force removes a running one.
type RemoveRequest struct {
	Version string `json:"version,omitempty"`
	ID      string `json:"id"`
	Force   bool   `json:"force,omitempty"`
}

// RemoveResult says whether the container was removed or was already absent.
type RemoveResult struct {
	Version       string `json:"version"`
	ID            string `json:"id"`
	AlreadyAbsent bool   `json:"alreadyAbsent,omitempty"`
}

// InspectRequest inspects one container by ID or name.
type InspectRequest struct {
	Version string `json:"version,omitempty"`
	ID      string `json:"id"`
}

// InspectResult is one container.
type InspectResult struct {
	Version   string    `json:"version"`
	Container Container `json:"container"`
}

// The container statuses.
const (
	StatusCreated = "created"
	StatusRunning = "running"
	StatusPaused  = "paused"
	StatusExited  = "exited"
	StatusDead    = "dead"
	StatusUnknown = "unknown"
)

// Container is the observed state and actual configuration of one container. It never
// carries environment values: EnvDigests holds the SHA-256 of each value, so a caller
// can compare a launch without the engine returning secrets.
type Container struct {
	ID         string            `json:"id"`
	Name       string            `json:"name"`
	Image      string            `json:"image"`
	ImageID    string            `json:"imageId,omitempty"`
	Labels     map[string]string `json:"labels,omitempty"`
	Entrypoint []string          `json:"entrypoint,omitempty"`
	Command    []string          `json:"command,omitempty"`
	EnvDigests map[string]string `json:"envDigests,omitempty"`
	WorkingDir string            `json:"workingDir,omitempty"`
	User       string            `json:"user,omitempty"`
	Network    string            `json:"network,omitempty"`
	ReadOnly   bool              `json:"readOnlyRootFS,omitempty"`
	Resources  Resources         `json:"resources,omitzero"`
	Mounts     []Mount           `json:"mounts,omitempty"`
	Devices    []Device          `json:"devices,omitempty"`
	Ports      []Port            `json:"ports,omitempty"` // published bindings, HostPort resolved
	State      State             `json:"state"`
}

// State is a container's runtime state.
type State struct {
	Status     string    `json:"status"`
	Running    bool      `json:"running"`
	PID        int       `json:"pid,omitempty"`
	ExitCode   int       `json:"exitCode,omitempty"`
	Health     string    `json:"health,omitempty"` // "", "starting", "healthy" or "unhealthy"
	StartedAt  time.Time `json:"startedAt,omitzero"`
	FinishedAt time.Time `json:"finishedAt,omitzero"`
}

// ListRequest lists containers that carry every label and, if Name is set, that exact name.
// An empty request lists nothing: it is refused, so a caller cannot touch foreign
// containers by accident.
type ListRequest struct {
	Version string            `json:"version,omitempty"`
	Labels  map[string]string `json:"labels,omitempty"`
	Name    string            `json:"name,omitempty"`
}

// ListResult is the matching containers, in engine order.
type ListResult struct {
	Version    string      `json:"version"`
	Containers []Container `json:"containers"`
}

// The log and exec bounds.
const (
	DefaultLogTail      = 200
	MaxLogTail          = 10000
	DefaultOutputBytes  = 1 << 20
	MaxOutputBytes      = 16 << 20
	DefaultExecDuration = 30 * time.Second
	MaxExecDuration     = 10 * time.Minute
)

// LogsRequest reads the tail of a container's combined output, bounded by lines and bytes.
type LogsRequest struct {
	Version  string    `json:"version,omitempty"`
	ID       string    `json:"id"`
	Tail     int       `json:"tail,omitempty"`
	MaxBytes int       `json:"maxBytes,omitempty"`
	Since    time.Time `json:"since,omitzero"`
}

// LogsResult is the bounded output.
type LogsResult struct {
	Version   string `json:"version"`
	Data      []byte `json:"data"`
	Truncated bool   `json:"truncated,omitempty"`
}

// ExecRequest runs a command in a running container, bounded by time and output.
type ExecRequest struct {
	Version     string        `json:"version,omitempty"`
	ID          string        `json:"id"`
	Command     []string      `json:"command"`
	Environment []EnvVar      `json:"environment,omitempty"`
	WorkingDir  string        `json:"workingDir,omitempty"`
	User        string        `json:"user,omitempty"`
	Timeout     time.Duration `json:"timeout,omitempty"`
	MaxBytes    int           `json:"maxBytes,omitempty"`
}

// ExecResult is the command's exit code and bounded output.
type ExecResult struct {
	Version   string `json:"version"`
	ExitCode  int    `json:"exitCode"`
	Stdout    []byte `json:"stdout"`
	Stderr    []byte `json:"stderr"`
	Truncated bool   `json:"truncated,omitempty"`
}

// NetworkRequest ensures or removes a named network.
type NetworkRequest struct {
	Version  string            `json:"version,omitempty"`
	Name     string            `json:"name"`
	Internal bool              `json:"internal,omitempty"`
	Labels   map[string]string `json:"labels,omitempty"`
}

// NetworkResult reports what happened.
type NetworkResult struct {
	Version string `json:"version"`
	Name    string `json:"name"`
	Created bool   `json:"created,omitempty"`
	Removed bool   `json:"removed,omitempty"`
}

// VolumeRequest ensures or removes a named volume.
type VolumeRequest struct {
	Version string            `json:"version,omitempty"`
	Name    string            `json:"name"`
	Labels  map[string]string `json:"labels,omitempty"`
}

// VolumeResult reports what happened.
type VolumeResult struct {
	Version string `json:"version"`
	Name    string `json:"name"`
	Created bool   `json:"created,omitempty"`
	Removed bool   `json:"removed,omitempty"`
}

// StatsRequest samples one container once.
type StatsRequest struct {
	Version string `json:"version,omitempty"`
	ID      string `json:"id"`
}

// StatsResult is one sample.
type StatsResult struct {
	Version          string  `json:"version"`
	CPUPercent       float64 `json:"cpuPercent"`
	MemoryBytes      int64   `json:"memoryBytes"`
	MemoryLimitBytes int64   `json:"memoryLimitBytes,omitempty"`
	PIDs             int64   `json:"pids"`
}

// The events bounds.
const (
	DefaultEventLimit = 1000
	MaxEventLimit     = MaxLogTail
)

// EventsRequest reads the events of containers carrying every label in [Since, Until).
// Until is required so the call is bounded; a window that ends in the future waits for
// it. At most Limit events are returned, the earliest first; zero means
// DefaultEventLimit.
//
// Events are observations. A missing event proves nothing, and an exit, kill or stop
// event is not confirmation that a container stopped: only an inspection confirms that.
type EventsRequest struct {
	Version string            `json:"version,omitempty"`
	Labels  map[string]string `json:"labels"`
	Since   time.Time         `json:"since"`
	Until   time.Time         `json:"until"`
	Limit   int               `json:"limit,omitempty"`
}

// The normalized event actions. Engines map their own actions onto these, keep the
// engine's action in Event.Raw, and leave out every other kind of event (exec, attach,
// mount, health and the like).
const (
	EventCreate  = "create"
	EventStart   = "start"
	EventExit    = "exit" // the main process ended (Docker "die", Podman "died")
	EventKill    = "kill" // a signal was sent; the container may still be running
	EventOOM     = "oom"
	EventStop    = "stop"    // a stop request finished
	EventDestroy = "destroy" // the container was removed (Podman "remove")
)

// Event is one container event.
type Event struct {
	ID     string    `json:"id"`
	Name   string    `json:"name,omitempty"`
	Action string    `json:"action"`
	Raw    string    `json:"raw,omitempty"` // the engine's own action
	Time   time.Time `json:"time"`
	// ExitCode is the main process's exit code on an exit event, when the engine reports it.
	ExitCode *int `json:"exitCode,omitempty"`
}

// EventsResult is the bounded list, in time order.
type EventsResult struct {
	Version   string  `json:"version"`
	Events    []Event `json:"events"`
	Truncated bool    `json:"truncated,omitempty"` // more events matched than were returned
}
