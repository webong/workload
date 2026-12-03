package oci

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"slices"
	"strings"
)

// ErrNoEngine is returned by Select when no engine is available with every capability.
var ErrNoEngine = &Error{Code: CodeUnsupported, Msg: "no available engine declares the required capabilities"}

// Select observes the engines in order and returns the first that is available and
// declares every required capability, with its observation. It never looks at an engine's
// name. Observation errors other than cancellation skip that engine.
func Select(ctx context.Context, engines []Engine, required ...Capability) (Engine, Observation, error) {
	for _, e := range engines {
		if e == nil {
			continue
		}
		obs, err := e.Observe(ctx, ObserveRequest{Version: Version})
		if err != nil {
			if CodeOf(err) == CodeCanceled {
				return nil, Observation{}, err
			}
			continue
		}
		if obs.Available && obs.Has(required...) {
			return e, obs, nil
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, Observation{}, Canceled(OpObserve, err)
	}
	return nil, Observation{}, ErrNoEngine
}

// requireOptional returns the optional interface T of e, or CodeUnsupported when e does not
// implement it.
func requireOptional[T any](e Engine, op Operation) (T, error) {
	impl, ok := e.(T)
	if !ok {
		var zero T
		return zero, Unsupported(op, "engine does not provide "+string(op))
	}
	return impl, nil
}

// EnsureNetwork creates a named network if absent, or returns CodeUnsupported.
func EnsureNetwork(ctx context.Context, e Engine, r NetworkRequest) (NetworkResult, error) {
	n, err := requireOptional[NetworkEngine](e, OpEnsureNetwork)
	if err != nil {
		return NetworkResult{}, err
	}
	return n.EnsureNetwork(ctx, r)
}

// RemoveNetwork removes a named network, or returns CodeUnsupported.
func RemoveNetwork(ctx context.Context, e Engine, r NetworkRequest) (NetworkResult, error) {
	n, err := requireOptional[NetworkEngine](e, OpRemoveNetwork)
	if err != nil {
		return NetworkResult{}, err
	}
	return n.RemoveNetwork(ctx, r)
}

// EnsureVolume creates a named volume if absent, or returns CodeUnsupported.
func EnsureVolume(ctx context.Context, e Engine, r VolumeRequest) (VolumeResult, error) {
	v, err := requireOptional[VolumeEngine](e, OpEnsureVolume)
	if err != nil {
		return VolumeResult{}, err
	}
	return v.EnsureVolume(ctx, r)
}

// RemoveVolume removes a named volume, or returns CodeUnsupported.
func RemoveVolume(ctx context.Context, e Engine, r VolumeRequest) (VolumeResult, error) {
	v, err := requireOptional[VolumeEngine](e, OpRemoveVolume)
	if err != nil {
		return VolumeResult{}, err
	}
	return v.RemoveVolume(ctx, r)
}

// Stats samples a container once, or returns CodeUnsupported.
func Stats(ctx context.Context, e Engine, r StatsRequest) (StatsResult, error) {
	s, err := requireOptional[StatsEngine](e, OpStats)
	if err != nil {
		return StatsResult{}, err
	}
	return s.Stats(ctx, r)
}

// Events reads a bounded window of container events, or returns CodeUnsupported.
func Events(ctx context.Context, e Engine, r EventsRequest) (EventsResult, error) {
	ev, err := requireOptional[EventsEngine](e, OpEvents)
	if err != nil {
		return EventsResult{}, err
	}
	return ev.Events(ctx, r)
}

// OptionalCapabilities returns the optional capabilities e implements, so a conformance
// check can hold its observation to them.
func OptionalCapabilities(e Engine) []Capability {
	var caps []Capability
	if _, ok := e.(NetworkEngine); ok {
		caps = append(caps, CapNetwork)
	}
	if _, ok := e.(VolumeEngine); ok {
		caps = append(caps, CapVolume)
	}
	if _, ok := e.(StatsEngine); ok {
		caps = append(caps, CapStats)
	}
	if _, ok := e.(EventsEngine); ok {
		caps = append(caps, CapEvents)
	}
	return caps
}

// EnvDigest is the digest Container.EnvDigests carries for one value.
func EnvDigest(value string) string {
	sum := sha256.Sum256([]byte(value))
	return hex.EncodeToString(sum[:])
}

// Matches reports whether an observed container still carries the launch configuration of
// spec that the engine reports back: image, entrypoint and command, plain environment
// values, working directory, user, network, read-only root, resources, and the presence of
// every secret name. Labels are the caller's to check.
func (c Container) Matches(spec ContainerSpec) bool {
	if NormalizeImage(c.Image) != NormalizeImage(spec.Image) {
		return false
	}
	if len(spec.Entrypoint) > 0 {
		want := append(append([]string{}, spec.Entrypoint...), spec.Command...)
		have := append(append([]string{}, c.Entrypoint...), c.Command...)
		if !slices.Equal(want, have) {
			return false
		}
	} else if len(spec.Command) > 0 && !slices.Equal(c.Command, spec.Command) {
		return false
	}
	for _, e := range spec.Environment {
		if c.EnvDigests[e.Name] != EnvDigest(e.Value) {
			return false
		}
	}
	for _, s := range spec.Secrets {
		if _, ok := c.EnvDigests[s.Name]; !ok {
			return false
		}
	}
	if spec.WorkingDir != "" && c.WorkingDir != spec.WorkingDir {
		return false
	}
	if spec.User != "" && c.User != spec.User {
		return false
	}
	if spec.Network != "" && c.Network != spec.Network {
		return false
	}
	if spec.ReadOnly != c.ReadOnly {
		return false
	}
	r := spec.Resources
	if (r.MemoryBytes > 0 && c.Resources.MemoryBytes != r.MemoryBytes) ||
		(r.MilliCPU > 0 && c.Resources.MilliCPU != r.MilliCPU) ||
		(r.PIDs > 0 && c.Resources.PIDs != r.PIDs) {
		return false
	}
	return true
}

// IsNotFound reports whether err is CodeNotFound.
func IsNotFound(err error) bool { return CodeOf(err) == CodeNotFound }

// IsUnsupported reports whether err is CodeUnsupported.
func IsUnsupported(err error) bool {
	var e *Error
	return errors.As(err, &e) && e.Code == CodeUnsupported
}

// NormalizeImage returns the fully qualified form of an image reference, as engines that
// resolve references report them: "busybox:1.36" is "docker.io/library/busybox:1.36", and
// a reference with neither tag nor digest has the tag "latest".
func NormalizeImage(ref string) string {
	name, digest, _ := strings.Cut(ref, "@")
	slash := strings.IndexByte(name, '/')
	if slash < 0 || !strings.ContainsAny(name[:slash], ".:") && name[:slash] != "localhost" {
		name = "docker.io/" + name
	}
	if rest, ok := strings.CutPrefix(name, "docker.io/"); ok && !strings.Contains(rest, "/") {
		name = "docker.io/library/" + rest
	}
	if digest != "" {
		return name + "@" + digest
	}
	if i := strings.LastIndexByte(name, ':'); i < 0 || strings.Contains(name[i:], "/") {
		name += ":latest"
	}
	return name
}
