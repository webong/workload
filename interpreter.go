package workload

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

// InterpreterProfile describes one interpreter as data. Shared code never
// branches on a profile's name: everything it needs is in these fields.
type InterpreterProfile struct {
	// Name identifies the profile in a Program's list of acceptable interpreters.
	Name string
	// Languages lists the languages the interpreter runs, such as "javascript".
	Languages []string
	// Executables lists the names to look for on the host, in order. The first
	// is also the command used inside Image.
	Executables []string
	// RunArguments come before the program file, whose own arguments follow it.
	RunArguments []string
	// EvalArguments come before inline source. Empty means the interpreter
	// cannot run inline source.
	EvalArguments []string
	// VersionArguments make the interpreter print its version. Empty means its
	// version is unknown, which never meets a minimum version.
	VersionArguments []string
	// Image supplies the interpreter for container launches. Empty means the
	// interpreter has no container launch. Pin images by digest in production.
	Image string
}

func (p InterpreterProfile) runs(language string) bool {
	for _, l := range p.Languages {
		if l == language {
			return true
		}
	}
	return false
}

func (p InterpreterProfile) validate() error {
	if strings.TrimSpace(p.Name) == "" {
		return fmt.Errorf("interpreter profile name is required")
	}
	if len(p.Languages) == 0 {
		return fmt.Errorf("interpreter profile %q has no languages", p.Name)
	}
	if len(p.Executables) == 0 {
		return fmt.Errorf("interpreter profile %q has no executable names", p.Name)
	}
	for _, name := range p.Executables {
		if name == "" || strings.ContainsRune(name, os.PathSeparator) || strings.ContainsRune(name, '/') {
			return fmt.Errorf("interpreter profile %q has invalid executable name %q", p.Name, name)
		}
	}
	return nil
}

// DefaultInterpreterProfiles returns profiles for common interpreters. Callers
// may extend or replace them; the images use major-version tags, so production
// hosts should supply profiles with images pinned by digest.
func DefaultInterpreterProfiles() []InterpreterProfile {
	return []InterpreterProfile{
		{Name: "node", Languages: []string{"javascript"}, Executables: []string{"node"}, EvalArguments: []string{"-e"}, VersionArguments: []string{"--version"}, Image: "node:22"},
		{Name: "bun", Languages: []string{"javascript", "typescript"}, Executables: []string{"bun"}, RunArguments: []string{"run"}, EvalArguments: []string{"-e"}, VersionArguments: []string{"--version"}, Image: "oven/bun:1"},
		{Name: "deno", Languages: []string{"javascript", "typescript"}, Executables: []string{"deno"}, RunArguments: []string{"run"}, EvalArguments: []string{"eval"}, VersionArguments: []string{"--version"}, Image: "denoland/deno:2"},
		{Name: "qjs", Languages: []string{"javascript"}, Executables: []string{"qjs"}, EvalArguments: []string{"-e"}},
		{Name: "php", Languages: []string{"php"}, Executables: []string{"php"}, EvalArguments: []string{"-r"}, VersionArguments: []string{"--version"}, Image: "php:8.3-cli"},
		{Name: "python3", Languages: []string{"python"}, Executables: []string{"python3"}, EvalArguments: []string{"-c"}, VersionArguments: []string{"--version"}, Image: "python:3.12-slim"},
		{Name: "lua", Languages: []string{"lua"}, Executables: []string{"lua", "lua5.4"}, EvalArguments: []string{"-e"}, VersionArguments: []string{"-v"}},
		{Name: "luajit", Languages: []string{"lua"}, Executables: []string{"luajit"}, EvalArguments: []string{"-e"}, VersionArguments: []string{"-v"}},
		{Name: "bash", Languages: []string{"shell"}, Executables: []string{"bash"}, EvalArguments: []string{"-c"}, VersionArguments: []string{"--version"}, Image: "bash:5"},
		{Name: "sh", Languages: []string{"shell"}, Executables: []string{"sh"}, EvalArguments: []string{"-c"}},
		{Name: "wasmtime", Languages: []string{"wasm"}, Executables: []string{"wasmtime"}, RunArguments: []string{"run"}, VersionArguments: []string{"--version"}},
	}
}

// InterpreterFinder discovers interpreter executables on the host without
// running them. Find returns absolute paths for the given names, best first.
// A name that is not found is left out; it is not an error. Results are a
// snapshot: an executable may disappear before it is launched.
type InterpreterFinder interface {
	Find(ctx context.Context, names []string) ([]string, error)
}

// PathFinder finds executables on a search path, using exec.LookPath rules.
// An empty Path means the process's PATH.
type PathFinder struct {
	Path string
}

func (f PathFinder) Find(ctx context.Context, names []string) ([]string, error) {
	var found []string
	for _, name := range names {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		path, err := f.lookPath(name)
		if err != nil {
			if errors.Is(err, exec.ErrNotFound) || errors.Is(err, os.ErrNotExist) || errors.Is(err, os.ErrPermission) {
				continue
			}
			return nil, fmt.Errorf("find %s: %w", name, err)
		}
		if path, err = filepath.Abs(path); err != nil {
			return nil, err
		}
		found = append(found, path)
	}
	return found, nil
}

func (f PathFinder) lookPath(name string) (string, error) {
	if f.Path == "" {
		return exec.LookPath(name)
	}
	for _, dir := range filepath.SplitList(f.Path) {
		if dir == "" || !filepath.IsAbs(dir) {
			continue
		}
		candidate := filepath.Join(dir, name)
		info, err := os.Stat(candidate)
		if err != nil || info.IsDir() || info.Mode()&0o111 == 0 {
			continue
		}
		return candidate, nil
	}
	return "", exec.ErrNotFound
}

// InterpreterChoice is one acceptable interpreter, optionally with a minimum
// version such as "22" or "8.1".
type InterpreterChoice struct {
	Name       string `json:"name"`
	MinVersion string `json:"min_version,omitempty"`
}

// Interpreter is a resolved interpreter: a host executable for a direct launch,
// or an image for a container launch.
type Interpreter struct {
	Profile InterpreterProfile
	// Path is the host executable. It is empty for a container launch.
	Path string
	// Version is the version the interpreter reported, or empty when unknown.
	Version string
	// Image is set for a container launch.
	Image string
}

// NoInterpreterError reports that no acceptable interpreter could be used.
type NoInterpreterError struct {
	Language string
	Reasons  []string
}

func (e *NoInterpreterError) Error() string {
	return fmt.Sprintf("no acceptable %s interpreter: %s", e.Language, strings.Join(e.Reasons, "; "))
}

// Interpreters resolves a program's acceptable interpreters against profiles
// and the host. It caches version probes by executable identity. It is safe
// for concurrent use.
type Interpreters struct {
	profiles     map[string]InterpreterProfile
	finder       InterpreterFinder
	probeTimeout time.Duration

	mu       sync.Mutex
	versions map[versionKey]string
}

// InterpretersConfig configures interpreter resolution. Nil Profiles means
// DefaultInterpreterProfiles, nil Finder means PathFinder{}, and a zero
// ProbeTimeout means five seconds.
type InterpretersConfig struct {
	Profiles     []InterpreterProfile
	Finder       InterpreterFinder
	ProbeTimeout time.Duration
}

func NewInterpreters(c InterpretersConfig) (*Interpreters, error) {
	profiles := c.Profiles
	if profiles == nil {
		profiles = DefaultInterpreterProfiles()
	}
	r := &Interpreters{profiles: map[string]InterpreterProfile{}, finder: c.Finder, probeTimeout: c.ProbeTimeout, versions: map[versionKey]string{}}
	if r.finder == nil {
		r.finder = PathFinder{}
	}
	if r.probeTimeout <= 0 {
		r.probeTimeout = 5 * time.Second
	}
	for _, p := range profiles {
		if err := p.validate(); err != nil {
			return nil, err
		}
		if _, ok := r.profiles[p.Name]; ok {
			return nil, fmt.Errorf("duplicate interpreter profile %q", p.Name)
		}
		p.Languages = append([]string(nil), p.Languages...)
		p.Executables = append([]string(nil), p.Executables...)
		p.RunArguments = append([]string(nil), p.RunArguments...)
		p.EvalArguments = append([]string(nil), p.EvalArguments...)
		p.VersionArguments = append([]string(nil), p.VersionArguments...)
		r.profiles[p.Name] = p
	}
	return r, nil
}

// Profile returns the named profile.
func (r *Interpreters) Profile(name string) (InterpreterProfile, bool) {
	p, ok := r.profiles[name]
	return p, ok
}

func (r *Interpreters) check(language string, choices []InterpreterChoice) error {
	if strings.TrimSpace(language) == "" {
		return fmt.Errorf("program language is required")
	}
	if len(choices) == 0 {
		return fmt.Errorf("program must list at least one acceptable interpreter")
	}
	seen := map[string]bool{}
	for _, c := range choices {
		p, ok := r.profiles[c.Name]
		if !ok {
			return fmt.Errorf("unknown interpreter %q", c.Name)
		}
		if seen[c.Name] {
			return fmt.Errorf("interpreter %q is listed twice", c.Name)
		}
		seen[c.Name] = true
		if !p.runs(language) {
			return fmt.Errorf("interpreter %q does not run %s", c.Name, language)
		}
		if c.MinVersion != "" {
			if _, ok := parseVersion(c.MinVersion); !ok {
				return fmt.Errorf("interpreter %q has invalid minimum version %q", c.Name, c.MinVersion)
			}
		}
	}
	return nil
}

// FindDirect returns the first acceptable interpreter, in the caller's order,
// that is on the host and meets its minimum version. It never returns an
// interpreter the caller did not list.
func (r *Interpreters) FindDirect(ctx context.Context, language string, choices []InterpreterChoice) (Interpreter, error) {
	if err := r.check(language, choices); err != nil {
		return Interpreter{}, err
	}
	missing := &NoInterpreterError{Language: language}
	for _, c := range choices {
		p := r.profiles[c.Name]
		paths, err := r.finder.Find(ctx, p.Executables)
		if err != nil {
			return Interpreter{}, err
		}
		if len(paths) == 0 {
			missing.Reasons = append(missing.Reasons, c.Name+" is not installed")
			continue
		}
		for _, path := range paths {
			version := ""
			if c.MinVersion != "" || len(p.VersionArguments) > 0 {
				version, err = r.version(ctx, p, path)
				if err != nil {
					return Interpreter{}, err
				}
			}
			if c.MinVersion != "" && !versionAtLeast(version, c.MinVersion) {
				reported := version
				if reported == "" {
					reported = "unknown"
				}
				missing.Reasons = append(missing.Reasons, fmt.Sprintf("%s at %s is version %s, below %s", c.Name, path, reported, c.MinVersion))
				continue
			}
			return Interpreter{Profile: p, Path: path, Version: version}, nil
		}
	}
	return Interpreter{}, missing
}

// FindImage returns the first acceptable interpreter, in the caller's order,
// whose profile supplies an image. An image is not probed, so a minimum version
// is the image author's responsibility; pin images that meet it.
func (r *Interpreters) FindImage(language string, choices []InterpreterChoice) (Interpreter, error) {
	if err := r.check(language, choices); err != nil {
		return Interpreter{}, err
	}
	missing := &NoInterpreterError{Language: language}
	for _, c := range choices {
		p := r.profiles[c.Name]
		if p.Image == "" {
			missing.Reasons = append(missing.Reasons, c.Name+" has no image")
			continue
		}
		return Interpreter{Profile: p, Image: p.Image}, nil
	}
	return Interpreter{}, missing
}

type versionKey struct {
	path    string
	size    int64
	modTime time.Time
}

// version runs the profile's version arguments once per executable identity.
// A failed probe or unparsable output is cached as an unknown version.
func (r *Interpreters) version(ctx context.Context, p InterpreterProfile, path string) (string, error) {
	if len(p.VersionArguments) == 0 {
		return "", nil
	}
	real, err := filepath.EvalSymlinks(path)
	if err != nil {
		return "", nil
	}
	info, err := os.Stat(real)
	if err != nil {
		return "", nil
	}
	key := versionKey{path: real, size: info.Size(), modTime: info.ModTime()}
	r.mu.Lock()
	v, ok := r.versions[key]
	r.mu.Unlock()
	if ok {
		return v, nil
	}
	probeCtx, cancel := context.WithTimeout(ctx, r.probeTimeout)
	defer cancel()
	command := exec.CommandContext(probeCtx, path, p.VersionArguments...)
	output := &limitedBuffer{limit: 4096}
	command.Stdout, command.Stderr = output, output
	command.WaitDelay = time.Second
	if err = command.Run(); err != nil {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		output.buffer.Reset()
	}
	v = ""
	if numbers, ok := parseVersion(output.buffer.String()); ok {
		v = formatVersion(numbers)
	}
	r.mu.Lock()
	r.versions[key] = v
	r.mu.Unlock()
	return v, nil
}

var versionPattern = regexp.MustCompile(`\d+(?:\.\d+)*`)

// parseVersion reads the first dotted number in text, such as "22.3.0" from
// "v22.3.0" or "5.2.15" from "GNU bash, version 5.2.15(1)-release".
func parseVersion(text string) ([]int, bool) {
	match := versionPattern.FindString(text)
	if match == "" {
		return nil, false
	}
	var numbers []int
	for _, part := range strings.Split(match, ".") {
		n, err := strconv.Atoi(part)
		if err != nil {
			return nil, false
		}
		numbers = append(numbers, n)
	}
	return numbers, true
}

func formatVersion(numbers []int) string {
	parts := make([]string, len(numbers))
	for i, n := range numbers {
		parts[i] = strconv.Itoa(n)
	}
	return strings.Join(parts, ".")
}

// versionAtLeast compares dotted versions; missing parts count as zero. An
// unknown version never meets a minimum.
func versionAtLeast(version, minimum string) bool {
	have, ok := parseVersion(version)
	if !ok || version == "" {
		return false
	}
	want, ok := parseVersion(minimum)
	if !ok {
		return false
	}
	for i := 0; i < len(have) || i < len(want); i++ {
		var h, w int
		if i < len(have) {
			h = have[i]
		}
		if i < len(want) {
			w = want[i]
		}
		if h != w {
			return h > w
		}
	}
	return true
}

// limitedBuffer keeps the first limit bytes written and reports whether any
// were dropped. Writes never fail, so a chatty program is never blocked.
type limitedBuffer struct {
	mu        sync.Mutex
	buffer    bytes.Buffer
	limit     int
	truncated bool
}

func (b *limitedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	room := b.limit - b.buffer.Len()
	if room < len(p) {
		b.truncated = true
		if room > 0 {
			b.buffer.Write(p[:room])
		}
		return len(p), nil
	}
	b.buffer.Write(p)
	return len(p), nil
}

func (b *limitedBuffer) wasTruncated() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.truncated
}

func (b *limitedBuffer) bytes() []byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]byte(nil), b.buffer.Bytes()...)
}
