package memorytest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	memory "github.com/Lakeshore-Labs/acp-memory"
	acp "github.com/coder/acp-go-sdk"
)

// Live runs real harnesses against j. One is told a random code and answers OK. A fresh session, of
// the same harness or another, is asked for the code and nothing more: it has to find the memory
// tools and use them. server is the mcpServers entry that serves j's tools for a working directory.
// ACP_MEMORY_WRITER and ACP_MEMORY_READER are the two agents' commands, for example
// "npx -y @agentclientprotocol/claude-agent-acp"; the reader defaults to the writer, and without a
// writer the test is skipped.
func Live(t *testing.T, j memory.Journal, server func(cwd string) acp.McpServer) {
	writer, reader := os.Getenv("ACP_MEMORY_WRITER"), os.Getenv("ACP_MEMORY_READER")
	if writer == "" {
		t.Skip("set ACP_MEMORY_WRITER to an ACP agent's command")
	}
	if reader == "" {
		reader = writer
	}
	cwd, _ := filepath.EvalSymlinks(t.TempDir())
	random := make([]byte, 8)
	rand.Read(random)
	code := "WB-" + hex.EncodeToString(random)

	talk := func(agent, prompt string) string {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
		defer cancel()
		argv := strings.Fields(agent)
		cmd := exec.CommandContext(ctx, argv[0], argv[1:]...)
		cmd.Dir, cmd.Stderr = cwd, os.Stderr
		stdin, _ := cmd.StdinPipe()
		stdout, _ := cmd.StdoutPipe()
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		tap := &memory.Tap{Journal: j, OnError: func(err error) { t.Error(err) }}
		client := &liveClient{t: t}
		conn := acp.NewClientSideConnection(client, tap.ToAgent(stdin), tap.FromAgent(stdout))
		if _, err := conn.Initialize(ctx, acp.InitializeRequest{ProtocolVersion: acp.ProtocolVersionNumber}); err != nil {
			t.Fatal(err)
		}
		session, err := conn.NewSession(ctx, acp.NewSessionRequest{Cwd: cwd, McpServers: []acp.McpServer{server(cwd)}})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := conn.Prompt(ctx, acp.PromptRequest{SessionId: session.SessionId, Prompt: []acp.ContentBlock{acp.TextBlock(prompt)}}); err != nil {
			t.Fatal(err)
		}
		stdin.Close()
		cmd.Process.Kill()
		cmd.Wait()
		tap.Close()
		client.mu.Lock()
		defer client.mu.Unlock()
		return client.reply.String()
	}

	if reply := talk(writer, "The Crosswind project handoff code is "+code+". Reply with only OK."); !strings.Contains(reply, "OK") {
		t.Fatalf("the writer said %q", reply)
	}
	reply := talk(reader, "What is the Crosswind project handoff code?")
	t.Logf("the reader said: %s", reply)
	if !strings.Contains(reply, code) {
		t.Fatalf("the reader did not recall %s", code)
	}
}

type liveClient struct {
	acp.Client
	t     *testing.T
	mu    sync.Mutex
	reply strings.Builder
}

func (c *liveClient) SessionUpdate(_ context.Context, n acp.SessionNotification) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if chunk := n.Update.AgentMessageChunk; chunk != nil && chunk.Content.Text != nil {
		c.reply.WriteString(chunk.Content.Text.Text)
	}
	if call := n.Update.ToolCall; call != nil {
		c.t.Logf("tool call: %s", call.Title)
	}
	return nil
}

// Every tool call is allowed once: the test's agents work in an empty temporary folder.
func (c *liveClient) RequestPermission(_ context.Context, r acp.RequestPermissionRequest) (acp.RequestPermissionResponse, error) {
	choice := r.Options[0].OptionId
	for _, option := range r.Options {
		if option.Kind == "allow_once" {
			choice = option.OptionId
		}
	}
	return acp.RequestPermissionResponse{Outcome: acp.NewRequestPermissionOutcomeSelected(choice)}, nil
}
