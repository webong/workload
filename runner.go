package workload

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
)

// Program is a program in a language, with the interpreters the caller accepts
// in order of preference. It is a Runner's configuration.
type Program struct {
	Language     string              `json:"language"`
	Interpreters []InterpreterChoice `json:"interpreters"`
	// Entry is the program file. On the host it is a relative path inside
	// WorkingDirectory, with no hidden segments, that resolves through any
	// symlinks to a regular file inside WorkingDirectory; the launch gets the
	// resolved absolute path. In a container it is a path inside the image.
	Entry string `json:"entry,omitempty"`
	// Source is inline program text, run through the interpreter's
	// EvalArguments. Set Entry or Source, not both.
	Source string `json:"source,omitempty"`
	// Arguments are passed to the program after its file or source.
	Arguments []string `json:"arguments,omitempty"`
	// Environment entries are KEY=value. Runs add them to a minimal environment
	// (see RunSpec.InheritEnvironment); the local driver adds them to the host
	// environment.
	Environment      []string `json:"environment,omitempty"`
	WorkingDirectory string   `json:"working_directory,omitempty"`
	// Image replaces the profile's image in container launches, for example an
	// image that contains the program. The first listed interpreter's command
	// is run inside it.
	Image     string         `json:"image,omitempty"`
	Endpoints []EndpointSpec `json:"endpoints,omitempty"`
	Limits    ResourceLimits `json:"limits,omitempty"`
}

func (p Program) validate(interpreters *Interpreters) error {
	if err := interpreters.check(p.Language, p.Interpreters); err != nil {
		return err
	}
	if (p.Entry == "") == (p.Source == "") {
		return fmt.Errorf("program needs an entry file or inline source, not both")
	}
	if p.Source != "" {
		for _, c := range p.Interpreters {
			if profile, _ := interpreters.Profile(c.Name); len(profile.EvalArguments) == 0 {
				return fmt.Errorf("interpreter %q cannot run inline source", c.Name)
			}
		}
	}
	if p.WorkingDirectory != "" && !filepath.IsAbs(p.WorkingDirectory) {
		return fmt.Errorf("program working directory must be absolute")
	}
	return nil
}

func (p Program) arguments(profile InterpreterProfile) []string {
	var args []string
	if p.Source != "" {
		args = append(append(args, profile.EvalArguments...), p.Source)
	} else {
		args = append(append(args, profile.RunArguments...), p.Entry)
	}
	return append(args, p.Arguments...)
}

// Runner is a Definition that runs programs through an interpreter. For the
// local driver it chooses the first acceptable interpreter installed on the
// host; for container drivers it uses the first acceptable interpreter with an
// image. It only prepares launches: drivers run them. Run executes a program
// once on the host.
type Runner struct {
	typeName     string
	interpreters *Interpreters
}

// NewRunner returns a Runner whose Definition type is typeName.
func NewRunner(typeName string, interpreters *Interpreters) (*Runner, error) {
	if strings.TrimSpace(typeName) == "" {
		return nil, fmt.Errorf("runner type name is required")
	}
	if interpreters == nil {
		return nil, fmt.Errorf("runner requires interpreters")
	}
	return &Runner{typeName: typeName, interpreters: interpreters}, nil
}

func (r *Runner) Type() string { return r.typeName }

// Supports reports true for every driver: the local driver gets a host
// interpreter and every other driver gets a container launch.
func (r *Runner) Supports(string) bool { return true }

func (r *Runner) Validate(_ context.Context, s Spec) error {
	p, err := decodeProgram(s.Configuration)
	if err != nil {
		return err
	}
	if err = p.validate(r.interpreters); err != nil {
		return err
	}
	if s.Driver == DriverLocal && p.Entry != "" {
		return checkEntryName(p.Entry)
	}
	return nil
}

func (r *Runner) Prepare(ctx context.Context, s Spec, placement Placement) (LaunchSpec, error) {
	p, err := decodeProgram(s.Configuration)
	if err != nil {
		return LaunchSpec{}, err
	}
	if err = p.validate(r.interpreters); err != nil {
		return LaunchSpec{}, err
	}
	launch, _, err := r.prepare(ctx, p, placement.Driver == DriverLocal)
	return launch, err
}

func (r *Runner) prepare(ctx context.Context, p Program, direct bool) (LaunchSpec, Interpreter, error) {
	launch := LaunchSpec{
		Environment:      append([]string(nil), p.Environment...),
		WorkingDirectory: p.WorkingDirectory,
		Endpoints:        append([]EndpointSpec(nil), p.Endpoints...),
		Limits:           p.Limits,
	}
	var chosen Interpreter
	var err error
	switch {
	case direct:
		if chosen, err = r.interpreters.FindDirect(ctx, p.Language, p.Interpreters); err != nil {
			return LaunchSpec{}, Interpreter{}, err
		}
		launch.Executable = chosen.Path
		if p.Entry != "" {
			if p.Entry, err = resolveEntry(p.WorkingDirectory, p.Entry); err != nil {
				return LaunchSpec{}, Interpreter{}, err
			}
		}
	case p.Image != "":
		profile, _ := r.interpreters.Profile(p.Interpreters[0].Name)
		chosen = Interpreter{Profile: profile, Image: p.Image}
		launch.Image, launch.Executable = p.Image, profile.Executables[0]
	default:
		if chosen, err = r.interpreters.FindImage(p.Language, p.Interpreters); err != nil {
			return LaunchSpec{}, Interpreter{}, err
		}
		launch.Image, launch.Executable = chosen.Image, chosen.Profile.Executables[0]
	}
	launch.Arguments = p.arguments(chosen.Profile)
	return launch, chosen, nil
}

func decodeProgram(configuration json.RawMessage) (Program, error) {
	var p Program
	decoder := json.NewDecoder(bytes.NewReader(configuration))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&p); err != nil {
		return Program{}, fmt.Errorf("decode program: %w", err)
	}
	return p, nil
}
