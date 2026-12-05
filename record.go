package memory

import (
	"context"
	"io"
	"os/exec"
	"strings"
)

// Record runs an ACP agent's command and records its conversation in j, passing the client's
// stream in to it and its stream out, unchanged. It is how a client that is not written in Go
// records: it starts a program that calls Record in place of the agent. When in ends the agent's
// input is closed, as ACP's stdio transport ends an agent, and Record returns when the agent has
// exited, with its error. Cancelling ctx, or a failure to write out, kills the agent.
func Record(ctx context.Context, j Journal, command []string, in io.Reader, out, stderr io.Writer) error {
	ctx, kill := context.WithCancel(ctx)
	defer kill()
	agent := exec.CommandContext(ctx, command[0], command[1:]...)
	agent.Stderr = stderr
	toAgent, err := agent.StdinPipe()
	if err != nil {
		return err
	}
	fromAgent, err := agent.StdoutPipe()
	if err != nil {
		return err
	}
	if err := agent.Start(); err != nil {
		return err
	}
	// What was said before a cancel is still recorded: the journal's context outlives the agent's.
	// An agent that gives no name of its own is named by its command, which is the same each time it
	// is run.
	tap := &Tap{Journal: j, Context: context.WithoutCancel(ctx), Agent: strings.Join(command, " ")}
	defer tap.Close()
	go func() {
		io.Copy(tap.ToAgent(toAgent), in)
		toAgent.Close()
	}()
	if _, err := io.Copy(out, tap.FromAgent(fromAgent)); err != nil {
		kill() // nobody is reading the agent any more: it would block on its next write
	}
	return agent.Wait()
}
