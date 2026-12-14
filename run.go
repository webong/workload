package workload

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"time"
)

const (
	defaultRunOutputBytes = 1 << 20
	defaultRunStopTimeout = 5 * time.Second
)

// RunSpec is one execution of a program on the host.
type RunSpec struct {
	Program Program
	// Stdin is the program's standard input. Nil means no input.
	Stdin []byte
	// MaxOutputBytes bounds stdout and stderr each. Zero means 1 MiB.
	MaxOutputBytes int
	// InheritEnvironment gives the program the host's environment. By default
	// a run gets only PATH, which is the chosen interpreter's directory followed
	// by /usr/bin:/bin, plus Program.Environment.
	InheritEnvironment bool
	// StopTimeout is how long the program has to exit after TERM before KILL,
	// and how long workload waits to confirm its process group is gone. Zero
	// means five seconds.
	StopTimeout time.Duration
}

// RunResult is a finished run. A non-zero ExitCode is a result, not an error;
// ExitCode is -1 when a signal ended the program.
type RunResult struct {
	Interpreter Interpreter
	Launch      LaunchSpec
	ExitCode    int
	Stdout      []byte
	Stderr      []byte
	// Truncated reports that stdout or stderr exceeded MaxOutputBytes.
	Truncated bool
	Duration  time.Duration
}

// Run executes a program once with the first acceptable interpreter installed
// on the host, and never restarts it. The run ends when the program exits;
// anything left in its process group is then killed. When ctx ends first, the
// group gets TERM, then KILL after StopTimeout, and Run returns the result so
// far with an error wrapping ctx.Err(). Run returns an error, never a result
// alone, when it cannot confirm the process group is gone.
//
// The program sees only PATH and its own Environment unless
// spec.InheritEnvironment is set, and its Entry must be a regular file inside
// its WorkingDirectory.
//
// Runs need Linux or macOS. Resource limits are refused, as they are for the
// local driver. Workload does not record, queue, retry or replay runs.
func (r *Runner) Run(ctx context.Context, spec RunSpec) (RunResult, error) {
	p := spec.Program
	if err := p.validate(r.interpreters); err != nil {
		return RunResult{}, err
	}
	if !processGroupsSupported {
		return RunResult{}, fmt.Errorf("runs require Linux or macOS")
	}
	if p.WorkingDirectory == "" {
		return RunResult{}, fmt.Errorf("run working directory is required")
	}
	if len(p.Endpoints) > 0 {
		return RunResult{}, fmt.Errorf("runs have no endpoints")
	}
	if p.Image != "" {
		return RunResult{}, fmt.Errorf("runs execute on the host; container runs are not supported yet")
	}
	if p.Limits != (ResourceLimits{}) {
		return RunResult{}, fmt.Errorf("run resource limits require an OS-specific driver; refusing to ignore requested limits")
	}
	if spec.MaxOutputBytes < 0 || spec.StopTimeout < 0 {
		return RunResult{}, fmt.Errorf("run output size and stop timeout must not be negative")
	}
	limit, stop := spec.MaxOutputBytes, spec.StopTimeout
	if limit == 0 {
		limit = defaultRunOutputBytes
	}
	if stop == 0 {
		stop = defaultRunStopTimeout
	}
	launch, chosen, err := r.prepare(ctx, p, true)
	if err != nil {
		return RunResult{}, err
	}
	if err = launch.validate(false); err != nil {
		return RunResult{}, err
	}
	// The discovered path is a snapshot: confirm it still exists before starting.
	if info, statErr := os.Stat(launch.Executable); statErr != nil || info.IsDir() {
		return RunResult{}, fmt.Errorf("interpreter %s is no longer at %s", chosen.Profile.Name, launch.Executable)
	}

	stdout, stderr := &limitedBuffer{limit: limit}, &limitedBuffer{limit: limit}
	command := exec.Command(launch.Executable, launch.Arguments...)
	command.Dir = launch.WorkingDirectory
	command.Env = runEnvironment(spec.InheritEnvironment, launch.Executable, launch.Environment)
	if spec.Stdin != nil {
		command.Stdin = bytes.NewReader(spec.Stdin)
	}
	command.Stdout, command.Stderr = stdout, stderr
	// A process outside the group that keeps the output pipes open must not
	// hold the run forever.
	command.WaitDelay = stop
	configureProcessGroup(command)

	started := time.Now()
	if err = command.Start(); err != nil {
		return RunResult{}, fmt.Errorf("start %s: %w", chosen.Profile.Name, err)
	}
	done := make(chan error, 1)
	go func() { done <- command.Wait() }()

	var waitErr, stopped error
	select {
	case waitErr = <-done:
	case <-ctx.Done():
		stopped = ctx.Err()
		_ = terminateProcessGroup(command)
		select {
		case waitErr = <-done:
		case <-time.After(stop):
			_ = killProcessGroup(command)
			waitErr = <-done
		}
	}
	result := RunResult{Interpreter: chosen, Launch: launch, Duration: time.Since(started)}

	// The program has exited. Remove whatever it left in its group, then
	// confirm the group is gone before reporting anything.
	if !processGroupExited(command) {
		_ = killProcessGroup(command)
		if !waitForProcessGroup(command, stop) {
			return RunResult{}, fmt.Errorf("run of %s ended but its process group did not exit", chosen.Profile.Name)
		}
	}

	result.Stdout, result.Stderr = stdout.bytes(), stderr.bytes()
	result.Truncated = stdout.wasTruncated() || stderr.wasTruncated()
	var exitErr *exec.ExitError
	switch {
	case waitErr == nil, errors.Is(waitErr, exec.ErrWaitDelay), errors.As(waitErr, &exitErr):
		result.ExitCode = command.ProcessState.ExitCode()
	default:
		return RunResult{}, fmt.Errorf("wait for %s: %w", chosen.Profile.Name, waitErr)
	}
	if stopped != nil {
		return result, fmt.Errorf("run of %s stopped: %w", chosen.Profile.Name, stopped)
	}
	return result, nil
}

func waitForProcessGroup(c *exec.Cmd, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for {
		if processGroupExited(c) {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(10 * time.Millisecond)
	}
}
