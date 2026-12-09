package cli

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"strconv"
	"strings"
	"time"

	"github.com/webong/workload/oci"
)

// ExecMarkerEnv names the environment entry that marks the processes of one exec. The
// engines add it to every exec, after the caller's entries, and the command's children
// inherit it, so the processes can be found again after the CLI has been stopped.
const ExecMarkerEnv = "WORKLOAD_OCI_EXEC"

// TerminateTimeout bounds the attempt to terminate a timed-out command.
const TerminateTimeout = 15 * time.Second

// NewExecMarker returns a random marker value for one exec.
func NewExecMarker() string {
	var b [12]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// ExecMarker is the environment entry for marker.
func ExecMarker(marker string) string { return ExecMarkerEnv + "=" + marker }

// terminateScript kills every process whose environment carries the marker ($1) and
// prints "terminated" only after two scans in a row, taken apart, found none. It needs a
// POSIX shell, grep and kill in the image, and runs as the exec's user, which may read
// and signal the command's processes.
const terminateScript = `m=$1
scan() {
	found=
	for d in /proc/[0-9]*; do
		p=${d#/proc/}
		[ "$p" = "$$" ] && continue
		grep -q "$m" "$d/environ" 2>/dev/null && found="$found $p"
	done
}
pause() { sleep 0.2 2>/dev/null || sleep 1; }
clean=0
i=0
while [ $i -lt 25 ]; do
	scan
	if [ -z "$found" ]; then
		clean=$((clean+1))
		[ $clean -ge 2 ] && { echo terminated; exit 0; }
	else
		clean=0
		kill -KILL $found 2>/dev/null
	fi
	pause
	i=$((i+1))
done
echo "processes remain:$found" >&2
exit 1
`

// TerminateCommand returns the in-container command that terminates the processes of
// the exec marked with marker.
func TerminateCommand(marker string) []string {
	return []string{"/bin/sh", "-c", terminateScript, "workload-terminate", ExecMarker(marker)}
}

// TerminateExec runs c, an engine's invocation of TerminateCommand, after an exec's
// context ended while its command ran, and returns the exec's error. The command is
// reported terminated only when the in-container scan confirmed it; otherwise the error
// says that it may still be running and why. cause is the exec's context error. ctx may
// already be done: the attempt gets its own bound of TerminateTimeout.
func TerminateExec(ctx context.Context, runner Runner, c Command, cause error) error {
	tctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), TerminateTimeout)
	defer cancel()
	c.MaxOutput = 4 << 10
	res, err := runner.Run(tctx, c)
	switch {
	case err != nil && tctx.Err() != nil:
		return oci.ExecCanceled(cause, false, "the attempt to terminate it timed out")
	case err != nil:
		return oci.ExecCanceled(cause, false, "the attempt to terminate it failed: "+err.Error())
	case res.ExitCode == 0 && strings.TrimSpace(string(res.Stdout)) == "terminated":
		return oci.ExecCanceled(cause, true, "")
	}
	why := FirstLine(ErrorText(res))
	if why == "" {
		why = "exit status " + strconv.Itoa(res.ExitCode)
	}
	return oci.ExecCanceled(cause, false, "it could not be terminated: "+why)
}
