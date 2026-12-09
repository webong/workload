package oci

import (
	"net/netip"
	"path"
	"regexp"
	"strings"
	"time"
)

// The bounds of validation.
const (
	MaxLabels        = 64
	MaxLabelKeyLen   = 128
	MaxLabelValueLen = 256
	MaxNameLen       = 128
	MaxImageRefLen   = 512
	MaxSecretRefLen  = 256
	MaxArgs          = 256
	MaxArgLen        = 8192
	MaxEnv           = 256
	MaxEnvValueLen   = 32768
	MaxMilliCPU      = 1 << 20
)

var (
	// A reference is [domain[:port]/]path[:tag][@digest], following the distribution grammar.
	imageRefPattern = regexp.MustCompile(`^` +
		`(?:(?:[a-zA-Z0-9]|[a-zA-Z0-9][a-zA-Z0-9-]*[a-zA-Z0-9])(?:\.(?:[a-zA-Z0-9]|[a-zA-Z0-9][a-zA-Z0-9-]*[a-zA-Z0-9]))*(?::[0-9]+)?/|localhost(?::[0-9]+)?/|\[[0-9a-fA-F:]+\](?::[0-9]+)?/)?` +
		`[a-z0-9]+(?:(?:\.|_|__|-+)[a-z0-9]+)*(?:/[a-z0-9]+(?:(?:\.|_|__|-+)[a-z0-9]+)*)*` +
		`(?::[\w][\w.-]{0,127})?` +
		`(?:@[A-Za-z][A-Za-z0-9]*(?:[-_+.][A-Za-z][A-Za-z0-9]*)*:[0-9a-fA-F]{32,})?$`)
	digestPattern   = regexp.MustCompile(`@sha256:[0-9a-f]{64}$`)
	namePattern     = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]*$`)
	labelKeyPattern = regexp.MustCompile(`^[a-z0-9](?:[a-z0-9._/-]*[a-z0-9])?$`)
	envNamePattern  = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
	secretRefChars  = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:/@+#=-]*$`)
	userPattern     = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9_.-]*(?::[A-Za-z0-9_][A-Za-z0-9_.-]*)?$`)
	platformPattern = regexp.MustCompile(`^[a-z0-9]+/[a-z0-9_]+(?:/[a-z0-9]+)?$`)
)

// ValidateImageRef checks an image reference. A digest, when present, must be well formed.
func ValidateImageRef(ref string) error {
	if ref == "" {
		return invalid("", "image", "image reference is required")
	}
	if len(ref) > MaxImageRefLen || !imageRefPattern.MatchString(ref) {
		return invalid("", "image", "image reference is malformed")
	}
	if i := strings.Index(ref, "@sha256:"); i >= 0 && !digestPattern.MatchString(ref) {
		return invalid("", "image", "sha256 digest must be 64 lowercase hex digits")
	}
	return nil
}

// ImagePinned reports whether ref names its content by digest.
func ImagePinned(ref string) bool { return digestPattern.MatchString(ref) }

// ValidateLabels checks caller-supplied ownership labels.
func ValidateLabels(labels map[string]string) error {
	if len(labels) > MaxLabels {
		return invalid("", "labels", "too many labels")
	}
	for k, v := range labels {
		if len(k) > MaxLabelKeyLen || !labelKeyPattern.MatchString(k) {
			return invalid("", "labels", "label key is malformed")
		}
		if len(v) > MaxLabelValueLen || !printable(v) {
			return invalid("", "labels", "label value is malformed")
		}
	}
	return nil
}

// ValidateName checks a container, network or volume name.
func ValidateName(field, name string) error {
	if name == "" || len(name) > MaxNameLen || !namePattern.MatchString(name) {
		return invalid("", field, "name is malformed")
	}
	return nil
}

// Validate checks a container specification without contacting an engine. It accepts only
// what every engine can express portably; an engine may still refuse an option it does not
// support, with CodeUnsupported.
func (s ContainerSpec) Validate() error {
	if err := ValidateName("name", s.Name); err != nil {
		return err
	}
	if err := ValidateImageRef(s.Image); err != nil {
		return err
	}
	if s.Platform != "" && !platformPattern.MatchString(s.Platform) {
		return invalid("", "platform", "platform must be os/arch[/variant]")
	}
	if err := validateArgs("entrypoint", s.Entrypoint); err != nil {
		return err
	}
	if err := validateArgs("command", s.Command); err != nil {
		return err
	}
	names := map[string]bool{}
	if len(s.Environment)+len(s.Secrets) > MaxEnv {
		return invalid("", "environment", "too many environment entries")
	}
	for _, e := range s.Environment {
		if !envNamePattern.MatchString(e.Name) || names[e.Name] {
			return invalid("", "environment", "environment name is malformed or repeated")
		}
		if len(e.Value) > MaxEnvValueLen || strings.ContainsRune(e.Value, 0) {
			return invalid("", "environment", "environment value is malformed")
		}
		names[e.Name] = true
	}
	for _, r := range s.Secrets {
		if !envNamePattern.MatchString(r.Name) || names[r.Name] {
			return invalid("", "secrets", "secret name is malformed or repeated")
		}
		if r.Ref == "" || len(r.Ref) > MaxSecretRefLen || !secretRefChars.MatchString(r.Ref) {
			return invalid("", "secrets", "secret reference is malformed")
		}
		names[r.Name] = true
	}
	if s.WorkingDir != "" && !cleanAbs(s.WorkingDir) {
		return invalid("", "workingDir", "working directory must be a clean absolute path")
	}
	if s.User != "" && !userPattern.MatchString(s.User) {
		return invalid("", "user", "user must be name or uid[:group]")
	}
	if err := validatePorts(s.Ports); err != nil {
		return err
	}
	if err := validateMounts(s.Mounts); err != nil {
		return err
	}
	for _, d := range s.Devices {
		if !cleanAbs(d.Source) || !strings.HasPrefix(d.Source, "/dev/") {
			return invalid("", "devices", "device source must be a path under /dev")
		}
		if d.Target != "" && !cleanAbs(d.Target) {
			return invalid("", "devices", "device target must be a clean absolute path")
		}
		if !validPermissions(d.Permissions) {
			return invalid("", "devices", "device permissions must be a subset of rwm")
		}
	}
	if err := s.Resources.Validate(); err != nil {
		return err
	}
	if s.Network != "" && s.Network != "none" && ValidateName("network", s.Network) != nil {
		return invalid("", "network", "network must be none or a network name")
	}
	if s.Network == "none" && len(s.Ports) > 0 {
		return invalid("", "ports", "ports cannot be published without a network")
	}
	return ValidateLabels(s.Labels)
}

// Validate checks resource ceilings.
func (r Resources) Validate() error {
	if r.MemoryBytes < 0 || r.MilliCPU < 0 || r.PIDs < 0 || r.MilliCPU > MaxMilliCPU {
		return invalid("", "resources", "resource limits are negative or exceed supported bounds")
	}
	return nil
}

func validateArgs(field string, args []string) error {
	if len(args) > MaxArgs {
		return invalid("", field, "too many arguments")
	}
	for _, a := range args {
		if len(a) > MaxArgLen || strings.ContainsRune(a, 0) {
			return invalid("", field, "argument is malformed")
		}
	}
	return nil
}

func validatePorts(ports []Port) error {
	names := map[string]bool{}
	seen := map[[2]any]bool{}
	for _, p := range ports {
		proto := p.Protocol
		if proto == "" {
			proto = "tcp"
		}
		if proto != "tcp" && proto != "udp" {
			return invalid("", "ports", "protocol must be tcp or udp")
		}
		if p.ContainerPort < 1 || p.ContainerPort > 65535 || p.HostPort < 0 || p.HostPort > 65535 {
			return invalid("", "ports", "port is out of range")
		}
		if p.HostIP != "" {
			if _, err := netip.ParseAddr(p.HostIP); err != nil {
				return invalid("", "ports", "host IP is malformed")
			}
		}
		key := [2]any{p.ContainerPort, proto}
		if seen[key] || (p.Name != "" && names[p.Name]) {
			return invalid("", "ports", "port or port name is repeated")
		}
		if p.Name != "" && ValidateName("ports", p.Name) != nil {
			return invalid("", "ports", "port name is malformed")
		}
		seen[key] = true
		names[p.Name] = p.Name != ""
	}
	return nil
}

func validateMounts(mounts []Mount) error {
	targets := map[string]bool{}
	for _, m := range mounts {
		if !cleanAbs(m.Target) || m.Target == "/" || targets[m.Target] {
			return invalid("", "mounts", "mount target must be a unique clean absolute path other than /")
		}
		targets[m.Target] = true
		switch m.Type {
		case MountBind:
			if !cleanAbs(m.Source) {
				return invalid("", "mounts", "bind source must be a clean absolute host path")
			}
		case MountVolume:
			if ValidateName("mounts", m.Source) != nil {
				return invalid("", "mounts", "volume source must be a volume name")
			}
		case MountTmpfs:
			if m.Source != "" {
				return invalid("", "mounts", "tmpfs has no source")
			}
		default:
			return invalid("", "mounts", "mount type must be bind, volume or tmpfs")
		}
	}
	return nil
}

// Validate checks a pull request.
func (r PullRequest) Validate() error {
	if err := checkVersion(OpPull, r.Version); err != nil {
		return err
	}
	if r.Platform != "" && !platformPattern.MatchString(r.Platform) {
		return invalid(OpPull, "platform", "platform must be os/arch[/variant]")
	}
	return withOp(OpPull, ValidateImageRef(r.Image))
}

// Validate checks a build request.
func (r BuildRequest) Validate() error {
	if err := checkVersion(OpBuild, r.Version); err != nil {
		return err
	}
	if err := ValidateImageRef(r.Tag); err != nil {
		return withOp(OpBuild, err)
	}
	if !cleanAbs(r.Context) {
		return invalid(OpBuild, "context", "build context must be a clean absolute path")
	}
	if r.File != "" && !cleanAbs(r.File) {
		return invalid(OpBuild, "file", "build file must be a clean absolute path")
	}
	if r.Target != "" && ValidateName("target", r.Target) != nil {
		return invalid(OpBuild, "target", "build target is malformed")
	}
	if r.Platform != "" && !platformPattern.MatchString(r.Platform) {
		return invalid(OpBuild, "platform", "platform must be os/arch[/variant]")
	}
	for k, v := range r.Args {
		if !envNamePattern.MatchString(k) || strings.ContainsRune(v, 0) {
			return invalid(OpBuild, "args", "build argument is malformed")
		}
	}
	return withOp(OpBuild, ValidateLabels(r.Labels))
}

// Validate checks a create request.
func (r CreateRequest) Validate() error {
	if err := checkVersion(OpCreate, r.Version); err != nil {
		return err
	}
	return withOp(OpCreate, r.Spec.Validate())
}

func validateID(op Operation, id string) error {
	if id == "" || len(id) > MaxNameLen || !namePattern.MatchString(id) {
		return invalid(op, "id", "container identity is required")
	}
	return nil
}

// Validate checks a start request.
func (r StartRequest) Validate() error {
	if err := checkVersion(OpStart, r.Version); err != nil {
		return err
	}
	return validateID(OpStart, r.ID)
}

// Validate checks a stop request.
func (r StopRequest) Validate() error {
	if err := checkVersion(OpStop, r.Version); err != nil {
		return err
	}
	if r.Timeout < 0 || r.Timeout > MaxExecDuration {
		return invalid(OpStop, "timeout", "stop timeout is out of range")
	}
	return validateID(OpStop, r.ID)
}

// Validate checks a remove request.
func (r RemoveRequest) Validate() error {
	if err := checkVersion(OpRemove, r.Version); err != nil {
		return err
	}
	return validateID(OpRemove, r.ID)
}

// Validate checks an inspect request.
func (r InspectRequest) Validate() error {
	if err := checkVersion(OpInspect, r.Version); err != nil {
		return err
	}
	return validateID(OpInspect, r.ID)
}

// Validate checks a list request. At least one label or the name is required.
func (r ListRequest) Validate() error {
	if err := checkVersion(OpList, r.Version); err != nil {
		return err
	}
	if len(r.Labels) == 0 && r.Name == "" {
		return invalid(OpList, "labels", "a label or name filter is required")
	}
	if r.Name != "" {
		if err := ValidateName("name", r.Name); err != nil {
			return withOp(OpList, err)
		}
	}
	return withOp(OpList, ValidateLabels(r.Labels))
}

// Normalize returns the request with defaults applied, after Validate.
func (r LogsRequest) Normalize() LogsRequest {
	if r.Tail == 0 {
		r.Tail = DefaultLogTail
	}
	if r.MaxBytes == 0 {
		r.MaxBytes = DefaultOutputBytes
	}
	return r
}

// Validate checks a logs request.
func (r LogsRequest) Validate() error {
	if err := checkVersion(OpLogs, r.Version); err != nil {
		return err
	}
	if r.Tail < 0 || r.Tail > MaxLogTail {
		return invalid(OpLogs, "tail", "tail is out of range")
	}
	if r.MaxBytes < 0 || r.MaxBytes > MaxOutputBytes {
		return invalid(OpLogs, "maxBytes", "maxBytes is out of range")
	}
	return validateID(OpLogs, r.ID)
}

// Normalize returns the request with defaults applied, after Validate.
func (r ExecRequest) Normalize() ExecRequest {
	if r.Timeout == 0 {
		r.Timeout = DefaultExecDuration
	}
	if r.MaxBytes == 0 {
		r.MaxBytes = DefaultOutputBytes
	}
	return r
}

// Validate checks an exec request.
func (r ExecRequest) Validate() error {
	if err := checkVersion(OpExec, r.Version); err != nil {
		return err
	}
	if err := validateID(OpExec, r.ID); err != nil {
		return err
	}
	if len(r.Command) == 0 {
		return invalid(OpExec, "command", "command is required")
	}
	if err := validateArgs("command", r.Command); err != nil {
		return withOp(OpExec, err)
	}
	for _, e := range r.Environment {
		if !envNamePattern.MatchString(e.Name) || strings.ContainsRune(e.Value, 0) {
			return invalid(OpExec, "environment", "environment entry is malformed")
		}
	}
	if r.WorkingDir != "" && !cleanAbs(r.WorkingDir) {
		return invalid(OpExec, "workingDir", "working directory must be a clean absolute path")
	}
	if r.User != "" && !userPattern.MatchString(r.User) {
		return invalid(OpExec, "user", "user must be name or uid[:group]")
	}
	if r.Timeout < 0 || r.Timeout > MaxExecDuration {
		return invalid(OpExec, "timeout", "timeout is out of range")
	}
	if r.MaxBytes < 0 || r.MaxBytes > MaxOutputBytes {
		return invalid(OpExec, "maxBytes", "maxBytes is out of range")
	}
	return nil
}

// Validate checks a network request.
func (r NetworkRequest) Validate(op Operation) error {
	if err := checkVersion(op, r.Version); err != nil {
		return err
	}
	if r.Name == "none" || r.Name == "host" || r.Name == "bridge" {
		return invalid(op, "name", "built-in networks are not managed")
	}
	if err := ValidateName("name", r.Name); err != nil {
		return withOp(op, err)
	}
	return withOp(op, ValidateLabels(r.Labels))
}

// Validate checks a volume request.
func (r VolumeRequest) Validate(op Operation) error {
	if err := checkVersion(op, r.Version); err != nil {
		return err
	}
	if err := ValidateName("name", r.Name); err != nil {
		return withOp(op, err)
	}
	return withOp(op, ValidateLabels(r.Labels))
}

// Validate checks a stats request.
func (r StatsRequest) Validate() error {
	if err := checkVersion(OpStats, r.Version); err != nil {
		return err
	}
	return validateID(OpStats, r.ID)
}

// Normalize returns the request with defaults applied, after Validate.
func (r EventsRequest) Normalize() EventsRequest {
	if r.Limit == 0 {
		r.Limit = DefaultEventLimit
	}
	return r
}

// Validate checks an events request.
func (r EventsRequest) Validate() error {
	if err := checkVersion(OpEvents, r.Version); err != nil {
		return err
	}
	if len(r.Labels) == 0 {
		return invalid(OpEvents, "labels", "a label filter is required")
	}
	if r.Since.IsZero() || r.Until.IsZero() || !r.Until.After(r.Since) || r.Until.Sub(r.Since) > 24*time.Hour {
		return invalid(OpEvents, "until", "a window of at most 24 hours is required")
	}
	if r.Limit < 0 || r.Limit > MaxEventLimit {
		return invalid(OpEvents, "limit", "limit is out of range")
	}
	return withOp(OpEvents, ValidateLabels(r.Labels))
}

func withOp(op Operation, err error) error {
	if e, ok := err.(*Error); ok && e.Op == "" {
		c := *e
		c.Op = op
		return &c
	}
	return err
}

func cleanAbs(p string) bool {
	return strings.HasPrefix(p, "/") && path.Clean(p) == p && !strings.ContainsRune(p, 0) && !strings.Contains(p, ":")
}

func validPermissions(p string) bool {
	if len(p) > 3 {
		return false
	}
	seen := map[rune]bool{}
	for _, c := range p {
		if (c != 'r' && c != 'w' && c != 'm') || seen[c] {
			return false
		}
		seen[c] = true
	}
	return true
}

func printable(s string) bool {
	for _, c := range s {
		if c < 0x20 || c == 0x7f {
			return false
		}
	}
	return true
}

// Validate checks an observe request.
func (r ObserveRequest) Validate() error { return checkVersion(OpObserve, r.Version) }
