package docker

import "github.com/webong/workload/oci/internal/cli"

// The CLI runner is shared by the CLI-driven engines; these names keep it reachable here.
type (
	// Command is one CLI invocation.
	Command = cli.Command
	// Result is a finished invocation. A non-zero ExitCode is not an error of Run.
	Result = cli.Result
	// Runner runs CLI commands.
	Runner = cli.Runner
	// ExecRunner runs commands as child processes.
	ExecRunner = cli.ExecRunner
	// SecretResolver returns the value of a secret reference. It is called only during
	// Create, and the value reaches the container through the CLI process environment,
	// never through its arguments.
	SecretResolver = cli.SecretResolver
)

// DefaultMaxOutput bounds a command's captured output when Command.MaxOutput is zero.
const DefaultMaxOutput = cli.DefaultMaxOutput
