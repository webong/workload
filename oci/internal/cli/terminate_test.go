package cli

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/webong/workload/oci"
)

type runnerFunc func(context.Context, Command) (Result, error)

func (f runnerFunc) Run(ctx context.Context, c Command) (Result, error) { return f(ctx, c) }

func TestTerminateExecReportsOnlyConfirmedTermination(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel() // the exec's context has ended; the attempt still runs
	cases := []struct {
		name       string
		res        Result
		err        error
		terminated bool
		says       string
	}{
		{"confirmed", Result{Stdout: []byte("terminated\n")}, nil, true, "terminated in the container"},
		{"processes remain", Result{ExitCode: 1, Stderr: []byte("processes remain: 12")}, nil, false, "processes remain: 12"},
		{"no shell", Result{ExitCode: 127, Stderr: []byte(`exec: "/bin/sh": stat /bin/sh: no such file or directory`)}, nil, false, "could not be terminated"},
		{"silent success", Result{}, nil, false, "may still be running"},
		{"runner failure", Result{}, errors.New("broken pipe"), false, "attempt to terminate it failed"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var got Command
			run := runnerFunc(func(rctx context.Context, c Command) (Result, error) {
				if rctx.Err() != nil {
					t.Fatal("the attempt inherited the exec's ended context")
				}
				got = c
				return tc.res, tc.err
			})
			marker := NewExecMarker()
			err := TerminateExec(ctx, run, Command{Args: append([]string{"exec", "c1"}, TerminateCommand(marker)...)}, context.DeadlineExceeded)
			if oci.CodeOf(err) != oci.CodeCanceled || !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("error %v", err)
			}
			if errors.Is(err, oci.ErrExecTerminated) != tc.terminated {
				t.Fatalf("terminated=%v, want %v: %v", errors.Is(err, oci.ErrExecTerminated), tc.terminated, err)
			}
			if !tc.terminated && !strings.Contains(err.Error(), "may still be running") {
				t.Fatalf("an unconfirmed termination does not say the command may still run: %v", err)
			}
			if !strings.Contains(err.Error(), tc.says) {
				t.Fatalf("error %q does not say %q", err, tc.says)
			}
			if got.Args[len(got.Args)-1] != ExecMarkerEnv+"="+marker {
				t.Fatalf("the marker is not the script's argument: %q", got.Args)
			}
		})
	}
}

func TestExecMarkersAreUnique(t *testing.T) {
	if a, b := NewExecMarker(), NewExecMarker(); a == b || len(a) != 24 {
		t.Fatalf("markers %q %q", a, b)
	}
}
