// Package oci is workload's container engine library: a small, versioned contract for
// observing an OCI engine and for pulling and building images, creating, starting,
// stopping, removing and inspecting containers, and reading bounded logs and exec
// output.
//
// The contract carries no consumer product types. Ownership is expressed only through
// caller-supplied labels, secrets only through opaque references that the engine resolves
// at launch, and placement, approvals and routing stay with the caller.
//
// Engines (Docker, Podman and Apple Container) live in their own packages and
// declare what they support through Observation.Capabilities. Shared code selects an
// engine by declared capability (Select) and never by its name. Network, volume, stats and
// events are optional capabilities with their own interfaces; asking an engine for one it
// does not declare returns an error whose code is CodeUnsupported.
//
// What an engine actually enforces is reported per sandbox class in
// Observation.Enforcement, and EnforcementFor narrows it to one launch and the container
// it created. A request never makes a class enforced.
package oci

import (
	"context"
	"errors"
	"fmt"
)

// Version is the contract version every request accepts and every result carries.
const Version = "workload.oci/v1"

// Operation names one engine operation. It appears in errors.
type Operation string

// The operations of the contract.
const (
	OpObserve       Operation = "observe"
	OpPull          Operation = "pull"
	OpBuild         Operation = "build"
	OpCreate        Operation = "create"
	OpStart         Operation = "start"
	OpStop          Operation = "stop"
	OpRemove        Operation = "remove"
	OpInspect       Operation = "inspect"
	OpList          Operation = "list"
	OpLogs          Operation = "logs"
	OpExec          Operation = "exec"
	OpEnsureNetwork Operation = "ensure-network"
	OpRemoveNetwork Operation = "remove-network"
	OpEnsureVolume  Operation = "ensure-volume"
	OpRemoveVolume  Operation = "remove-volume"
	OpStats         Operation = "stats"
	OpEvents        Operation = "events"
)

// Engine is the core every engine implements. Every method honors ctx: a canceled or
// expired context returns an error whose code is CodeCanceled, and a canceled
// operation's outcome on the engine may be unknown (see Create).
type Engine interface {
	// Observe reports the engine's availability, platform, capabilities and enforcement.
	// An unreachable engine is an Observation with Available false, not an error.
	Observe(context.Context, ObserveRequest) (Observation, error)
	Pull(context.Context, PullRequest) (PullResult, error)
	Build(context.Context, BuildRequest) (BuildResult, error)
	// Create creates a stopped container. When it returns an error the container may
	// still have been created; callers that need certainty List by name and labels.
	Create(context.Context, CreateRequest) (CreateResult, error)
	Start(context.Context, StartRequest) (StartResult, error)
	// Stop stops a container and reports whether termination was confirmed by a
	// subsequent inspection. A transport failure is never confirmation.
	Stop(context.Context, StopRequest) (StopResult, error)
	// Remove removes a container. A container that is already absent is not an error.
	Remove(context.Context, RemoveRequest) (RemoveResult, error)
	// Inspect returns one container, or CodeNotFound when the engine confirms it is absent.
	Inspect(context.Context, InspectRequest) (InspectResult, error)
	// List returns the containers matching every label and the exact name, if given.
	List(context.Context, ListRequest) (ListResult, error)
	Logs(context.Context, LogsRequest) (LogsResult, error)
	Exec(context.Context, ExecRequest) (ExecResult, error)
}

// NetworkEngine is implemented by engines that declare CapNetwork.
type NetworkEngine interface {
	EnsureNetwork(context.Context, NetworkRequest) (NetworkResult, error)
	RemoveNetwork(context.Context, NetworkRequest) (NetworkResult, error)
}

// VolumeEngine is implemented by engines that declare CapVolume.
type VolumeEngine interface {
	EnsureVolume(context.Context, VolumeRequest) (VolumeResult, error)
	RemoveVolume(context.Context, VolumeRequest) (VolumeResult, error)
}

// StatsEngine is implemented by engines that declare CapStats.
type StatsEngine interface {
	Stats(context.Context, StatsRequest) (StatsResult, error)
}

// EventsEngine is implemented by engines that declare CapEvents.
type EventsEngine interface {
	Events(context.Context, EventsRequest) (EventsResult, error)
}

// Code is the stable classification of an error.
type Code string

// The error codes.
const (
	CodeInvalid     Code = "invalid"     // the request failed validation
	CodeUnsupported Code = "unsupported" // the engine does not support the operation or option
	CodeNotFound    Code = "not_found"   // the engine confirmed the object is absent
	CodeConflict    Code = "conflict"    // the object exists with another identity or state
	CodeUnavailable Code = "unavailable" // the engine could not be reached
	CodeCanceled    Code = "canceled"    // the context ended first; the outcome may be unknown
	CodeFailed      Code = "failed"      // the engine reported another failure
)

// Error is the error every operation returns. Its message never contains a secret value.
type Error struct {
	Code  Code
	Op    Operation
	Field string // the request field that failed validation, if any
	Msg   string
	Err   error
}

func (e *Error) Error() string {
	s := string(e.Code)
	if e.Op != "" {
		s = string(e.Op) + ": " + s
	}
	if e.Field != "" {
		s += " " + e.Field
	}
	if e.Msg != "" {
		s += ": " + e.Msg
	}
	if e.Err != nil {
		s += ": " + e.Err.Error()
	}
	return "oci " + s
}

func (e *Error) Unwrap() error { return e.Err }

// CodeOf returns the code of err, CodeCanceled for a context error, CodeFailed for any
// other non-nil error, and "" for nil.
func CodeOf(err error) Code {
	if err == nil {
		return ""
	}
	var e *Error
	if errors.As(err, &e) {
		return e.Code
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return CodeCanceled
	}
	return CodeFailed
}

// Errorf builds an *Error. Engines use it so codes stay uniform.
func Errorf(code Code, op Operation, format string, args ...any) *Error {
	return &Error{Code: code, Op: op, Msg: fmt.Sprintf(format, args...)}
}

// Unsupported returns the error for an operation or option the engine does not support.
func Unsupported(op Operation, what string) *Error {
	return &Error{Code: CodeUnsupported, Op: op, Msg: what}
}

// ErrExecTerminated is matched, through errors.Is, by the CodeCanceled error of an exec
// whose timeout or context ended while its command ran, when the engine then terminated
// the command in the container and confirmed that none of its processes remain. Without
// it, the command may still be running.
var ErrExecTerminated = errors.New("the command was terminated in the container")

// ExecCanceled returns the error of an exec whose context ended while its command ran.
// terminated says whether the engine confirmed that the command no longer runs; when it
// did not, why says what stopped it from confirming, if anything was tried.
func ExecCanceled(ctxErr error, terminated bool, why string) *Error {
	if terminated {
		return &Error{Code: CodeCanceled, Op: OpExec, Err: execTerminated{ctxErr}}
	}
	msg := "the command may still be running in the container"
	if why != "" {
		msg += "; " + why
	}
	return &Error{Code: CodeCanceled, Op: OpExec, Msg: msg, Err: ctxErr}
}

// execTerminated wraps the context error of a confirmed termination.
type execTerminated struct{ ctxErr error }

func (e execTerminated) Error() string {
	if e.ctxErr == nil {
		return ErrExecTerminated.Error()
	}
	return ErrExecTerminated.Error() + ": " + e.ctxErr.Error()
}

func (e execTerminated) Unwrap() []error { return []error{ErrExecTerminated, e.ctxErr} }

// Canceled wraps a context error.
func Canceled(op Operation, err error) *Error { return &Error{Code: CodeCanceled, Op: op, Err: err} }

func invalid(op Operation, field, msg string) *Error {
	return &Error{Code: CodeInvalid, Op: op, Field: field, Msg: msg}
}

func checkVersion(op Operation, v string) error {
	if v != "" && v != Version {
		return invalid(op, "version", "unsupported contract version")
	}
	return nil
}
