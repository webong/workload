package oci

// RequiredCapabilities returns the capabilities an engine must declare to express spec.
func RequiredCapabilities(spec ContainerSpec) []Capability {
	caps := []Capability{CapContainer}
	add := func(c Capability) {
		for _, have := range caps {
			if have == c {
				return
			}
		}
		caps = append(caps, c)
	}
	if len(spec.Ports) > 0 {
		add(CapPortPublish)
	}
	for _, m := range spec.Mounts {
		switch m.Type {
		case MountBind:
			add(CapMountBind)
		case MountVolume:
			add(CapMountVolume)
		case MountTmpfs:
			add(CapMountTmpfs)
		}
	}
	if len(spec.Devices) > 0 {
		add(CapDevices)
	}
	if spec.Resources.MemoryBytes > 0 {
		add(CapMemoryLimit)
	}
	if spec.Resources.MilliCPU > 0 {
		add(CapCPULimit)
	}
	if spec.Resources.PIDs > 0 {
		add(CapPIDsLimit)
	}
	switch spec.Network {
	case "":
	case "none":
		add(CapNetworkNone)
	default:
		add(CapNetworkNamed)
	}
	if spec.ReadOnly {
		add(CapReadOnlyRootFS)
	}
	if len(spec.Secrets) > 0 {
		add(CapSecretEnv)
	}
	return caps
}

// CheckSupported returns CodeUnsupported, naming the first missing capability, when obs
// does not declare everything spec needs. Engines call it before creating anything, so an
// option is refused rather than silently dropped.
func CheckSupported(obs Observation, spec ContainerSpec) error {
	if !obs.Available {
		return &Error{Code: CodeUnavailable, Op: OpCreate, Msg: "engine is unavailable"}
	}
	for _, c := range RequiredCapabilities(spec) {
		if !obs.Has(c) {
			return Unsupported(OpCreate, "engine does not declare "+string(c))
		}
	}
	return nil
}
