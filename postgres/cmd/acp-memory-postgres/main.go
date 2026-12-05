// acp-memory-postgres puts the memory journal in PostgreSQL to work for a client that is not
// written in Go, both ways ACP gives it. The connection string is read from ACP_MEMORY_POSTGRES, so
// that it is not an argument.
//
// Started in place of the agent, it runs the agent and records the conversation:
//
//	acp-memory-postgres -- npx -y @agentclientprotocol/claude-agent-acp
//
// Named in ACP's mcpServers, it serves the memory tools of one working directory over stdio:
//
//	acp-memory-postgres -cwd /work/dir
//
// The agent gets memory_describe and memory_query as well when ACP_MEMORY_POSTGRES_QUERIES is the
// connection string of the role the model's SQL runs as (postgres.Journal.WithQueries).
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"

	memory "github.com/Lakeshore-Labs/acp-memory"
	"github.com/Lakeshore-Labs/acp-memory/postgres"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func main() {
	cwd := flag.String("cwd", "", "the working directory whose sessions the tools read")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := run(ctx, *cwd, flag.Args()); err != nil {
		fmt.Fprintln(os.Stderr, "acp-memory-postgres:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, cwd string, agent []string) error {
	url := os.Getenv("ACP_MEMORY_POSTGRES")
	if url == "" || (cwd != "") == (len(agent) > 0) {
		return fmt.Errorf("set ACP_MEMORY_POSTGRES, and give either -cwd DIR to serve the tools or -- COMMAND to record an agent")
	}
	j, err := postgres.Open(ctx, url)
	if err != nil {
		return err
	}
	defer j.Close()
	if len(agent) > 0 {
		return memory.Record(ctx, j, agent, os.Stdin, os.Stdout, os.Stderr)
	}
	var journal memory.Journal = j
	if queries := os.Getenv("ACP_MEMORY_POSTGRES_QUERIES"); queries != "" {
		pool, err := pgxpool.New(ctx, queries)
		if err != nil {
			return err
		}
		defer pool.Close()
		journal = j.WithQueries(pool)
	}
	return memory.NewServer(journal, cwd).Run(ctx, &mcp.StdioTransport{})
}
