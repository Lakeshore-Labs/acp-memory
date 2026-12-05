package sqlite_test

import (
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	memory "github.com/Lakeshore-Labs/acp-memory"
	"github.com/Lakeshore-Labs/acp-memory/memorytest"
	"github.com/Lakeshore-Labs/acp-memory/sqlite"
	acp "github.com/coder/acp-go-sdk"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func open(t *testing.T) (*sqlite.Journal, string) {
	file := filepath.Join(t.TempDir(), "journal.sqlite")
	j, err := sqlite.Open(file)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { j.Close() })
	return j, file
}

func TestJournal(t *testing.T) {
	j, _ := open(t)
	memorytest.Run(t, j)
}

// A query that never ends is stopped, and the tool says so.
func TestARunawayQueryIsStopped(t *testing.T) {
	t.Parallel()
	j, _ := open(t)
	tools := memorytest.Client(t, memory.NewServer(j, "any"))
	message := tools.Fail(t, "sessions_query", map[string]any{"sql": "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c) SELECT count(*) FROM c"})
	if !strings.Contains(message, "ran longer") {
		t.Fatalf("runaway query: %q", message)
	}
}

// The same tools reach an agent both ways ACP's mcpServers can name them: a command it runs, which
// opens the journal's file itself, and a URL, where the host decides the scope from the request.
func TestTheToolsAreServedOverStdioAndHTTP(t *testing.T) {
	j, file := open(t)
	scope := "/work/orchard"
	if _, err := j.Append(t.Context(), memory.Entry{Cwd: scope, Session: "s", Role: "user", Body: "The gate code is Marrowfield.", Record: "[]", Time: time.Now()}); err != nil {
		t.Fatal(err)
	}
	command := filepath.Join(t.TempDir(), "acp-memory-sqlite")
	if out, err := exec.Command("go", "build", "-o", command, "./cmd/acp-memory-sqlite").CombinedOutput(); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	web := httptest.NewServer(memory.Handler(j, func(r *http.Request) string {
		if r.Header.Get("Authorization") == "Bearer good" {
			return scope
		}
		return ""
	}))
	defer web.Close()
	bearer := func(token string) *http.Client {
		return &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
			r = r.Clone(r.Context())
			r.Header.Set("Authorization", "Bearer "+token)
			return http.DefaultTransport.RoundTrip(r)
		})}
	}
	for name, transport := range map[string]mcp.Transport{
		"stdio": &mcp.CommandTransport{Command: exec.Command(command, "-db", file, "-cwd", scope)},
		"http":  &mcp.StreamableClientTransport{Endpoint: web.URL, HTTPClient: bearer("good")},
	} {
		session, err := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "1"}, nil).Connect(t.Context(), transport, nil)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		var found struct{ Hits []struct{ Snippet string } }
		memorytest.ToolClient{Session: session}.Call(t, "sessions_search", map[string]any{"query": "gate code"}, &found)
		if len(found.Hits) != 1 || !strings.Contains(found.Hits[0].Snippet, "Marrowfield") {
			t.Errorf("%s: %+v", name, found)
		}
		session.Close()
	}
	if session, err := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "1"}, nil).Connect(t.Context(), &mcp.StreamableClientTransport{Endpoint: web.URL, HTTPClient: bearer("bad")}, nil); err == nil {
		session.Close()
		t.Error("a request with no scope was served")
	}
}

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// ACP_MEMORY_RECALL is a corpus with known answers, as memorytest.Recall reads it.
func TestRecall(t *testing.T) {
	file := os.Getenv("ACP_MEMORY_RECALL")
	if file == "" {
		t.Skip("set ACP_MEMORY_RECALL to a corpus file")
	}
	j, _ := open(t)
	memorytest.Recall(t, j, file)
}

// The command, started in place of an agent, records what the agent and its client say, for a
// client that is not written in Go. The agent here is this test binary, running the scripted one.
func TestTheCommandRecordsAnAgentItRuns(t *testing.T) {
	if os.Getenv("ACP_MEMORY_SCRIPTED_AGENT") != "" {
		memorytest.ScriptedAgent(os.Stdin, os.Stdout, nil)
		return
	}
	j, file := open(t)
	command := filepath.Join(t.TempDir(), "acp-memory-sqlite")
	if out, err := exec.Command("go", "build", "-o", command, "./cmd/acp-memory-sqlite").CombinedOutput(); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	recorder := exec.Command(command, "-db", file, "--", os.Args[0], "-test.run=TestTheCommandRecordsAnAgentItRuns")
	recorder.Env = append(os.Environ(), "ACP_MEMORY_SCRIPTED_AGENT=1")
	recorder.Stderr = os.Stderr
	stdin, _ := recorder.StdinPipe()
	stdout, _ := recorder.StdoutPipe()
	if err := recorder.Start(); err != nil {
		t.Fatal(err)
	}
	conn := acp.NewClientSideConnection(memorytest.QuietClient{}, stdin, stdout)
	session, err := conn.NewSession(t.Context(), acp.NewSessionRequest{Cwd: "/work/orchard", McpServers: []acp.McpServer{}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Prompt(t.Context(), acp.PromptRequest{SessionId: session.SessionId, Prompt: []acp.ContentBlock{acp.TextBlock("Where is the Marrowfield gate?")}}); err != nil {
		t.Fatal(err)
	}
	stdin.Close()
	if err := recorder.Wait(); err != nil {
		t.Fatal(err)
	}
	entries := memorytest.Recorded(t, j, "/work/orchard")
	if len(entries) != 4 || entries[0].Body != "Where is the Marrowfield gate?" || entries[3].Body != "All done." {
		t.Fatalf("recorded through the command: %+v", entries)
	}
}

// A host and the tools command it gives its agent open the same journal at the same moment, and so
// do two hosts that share one: each waits for the other instead of failing.
func TestSeveralProcessesOpenANewJournalAtOnce(t *testing.T) {
	file := filepath.Join(t.TempDir(), "journal.sqlite")
	errs := make(chan error)
	for range 16 {
		go func() {
			j, err := sqlite.Open(file)
			if err == nil {
				_, err = j.Append(t.Context(), memory.Entry{Cwd: "/w", Session: "s", Role: "user", Body: "hello", Record: "[]", Time: time.Now()})
				j.Close()
			}
			errs <- err
		}()
	}
	for range 16 {
		if err := <-errs; err != nil {
			t.Error(err)
		}
	}
}
