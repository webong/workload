package docker

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"time"
)

// Command is one CLI invocation.
type Command struct {
	Binary string
	Args   []string
	// Env adds entries to the CLI process's environment. Secret values travel only here.
	Env []string
	// MaxOutput bounds each of stdout and stderr; zero means DefaultMaxOutput.
	MaxOutput int
	// Combined writes stderr into stdout, in order.
	Combined bool
	// KeepTail keeps the last MaxOutput bytes instead of the first.
	KeepTail bool
}

// DefaultMaxOutput bounds a command's captured output when Command.MaxOutput is zero.
const DefaultMaxOutput = 4 << 20

// Result is a finished invocation. A non-zero ExitCode is not an error of Run.
type Result struct {
	Stdout, Stderr []byte
	ExitCode       int
	Truncated      bool
}

// Runner runs CLI commands. Run returns an error only when the command could not be run
// or the context ended; a command that ran and failed reports its ExitCode.
type Runner interface {
	Run(context.Context, Command) (Result, error)
}

// ExecRunner runs commands as child processes.
type ExecRunner struct{}

// Run implements Runner.
func (ExecRunner) Run(ctx context.Context, c Command) (Result, error) {
	limit := c.MaxOutput
	if limit <= 0 {
		limit = DefaultMaxOutput
	}
	cmd := exec.CommandContext(ctx, c.Binary, c.Args...)
	cmd.WaitDelay = 5 * time.Second
	if len(c.Env) > 0 {
		cmd.Env = append(os.Environ(), c.Env...)
	}
	stdout := &boundedBuffer{limit: limit, tail: c.KeepTail}
	stderr := &boundedBuffer{limit: limit, tail: c.KeepTail}
	cmd.Stdout = stdout
	cmd.Stderr = stderr
	if c.Combined {
		cmd.Stderr = stdout
	}
	err := cmd.Run()
	res := Result{Stdout: stdout.Bytes(), Stderr: stderr.Bytes(), Truncated: stdout.truncated || stderr.truncated}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return res, ctxErr
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		res.ExitCode = exitErr.ExitCode()
		return res, nil
	}
	return res, err
}

// boundedBuffer keeps at most limit bytes: the first ones, or the last ones when tail is set.
type boundedBuffer struct {
	buf       bytes.Buffer
	limit     int
	tail      bool
	truncated bool
}

func (b *boundedBuffer) Write(p []byte) (int, error) {
	n := len(p)
	if !b.tail {
		room := b.limit - b.buf.Len()
		if room <= 0 {
			b.truncated = b.truncated || n > 0
			return n, nil
		}
		if len(p) > room {
			p = p[:room]
			b.truncated = true
		}
		b.buf.Write(p)
		return n, nil
	}
	b.buf.Write(p)
	if over := b.buf.Len() - b.limit; over > 0 {
		b.truncated = true
		kept := append([]byte(nil), b.buf.Bytes()[over:]...)
		b.buf.Reset()
		b.buf.Write(kept)
	}
	return n, nil
}

func (b *boundedBuffer) Bytes() []byte { return append([]byte(nil), b.buf.Bytes()...) }
