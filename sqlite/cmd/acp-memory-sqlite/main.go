// acp-memory-sqlite puts the memory journal in a SQLite file to work for a client that is not
// written in Go, both ways ACP gives it.
//
// Started in place of the agent, it runs the agent and records the conversation:
//
//	acp-memory-sqlite -db /path/journal.sqlite -- npx -y @agentclientprotocol/claude-agent-acp
//
// Named in ACP's mcpServers, it serves the memory tools of one working directory over stdio:
//
//	acp-memory-sqlite -db /path/journal.sqlite -cwd /work/dir
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"

	memory "github.com/Lakeshore-Labs/acp-memory"
	"github.com/Lakeshore-Labs/acp-memory/sqlite"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func main() {
	file := flag.String("db", "", "the journal's SQLite file")
	cwd := flag.String("cwd", "", "the working directory whose sessions the tools read")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	err := fmt.Errorf("give -db FILE, and either -cwd DIR to serve the tools or -- COMMAND to record an agent")
	if agent := flag.Args(); *file != "" && (*cwd != "") != (len(agent) > 0) {
		var j *sqlite.Journal
		if j, err = sqlite.Open(*file); err == nil {
			defer j.Close()
			if len(agent) > 0 {
				err = memory.Record(ctx, j, agent, os.Stdin, os.Stdout, os.Stderr)
			} else {
				err = memory.NewServer(j, *cwd).Run(ctx, &mcp.StdioTransport{})
			}
		}
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "acp-memory-sqlite:", err)
		os.Exit(1)
	}
}
