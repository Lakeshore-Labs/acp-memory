package memory_test

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	memory "github.com/Lakeshore-Labs/acp-memory"
)

// play sends a conversation through a tap and returns what the journal holds: each line is one
// JSON-RPC message, ">" from the client and "<" from the agent.
func play(t *testing.T, conversation ...string) []string {
	t.Helper()
	j := &inMemory{}
	tap := &memory.Tap{Journal: j, OnError: func(err error) { t.Error(err) }}
	toAgent, fromAgent := tap.ToAgent(io.Discard), &lines{}
	agent := tap.FromAgent(fromAgent)
	buf := make([]byte, 1<<12)
	for _, message := range conversation {
		if message[0] == '>' {
			fmt.Fprintln(toAgent, message[1:])
			continue
		}
		fromAgent.data = append(fromAgent.data, message[1:]+"\n"...)
		for len(fromAgent.data) > 0 {
			agent.Read(buf)
		}
	}
	tap.Close()
	var recorded []string
	for _, e := range j.entries {
		recorded = append(recorded, e.Cwd+" "+e.Session+" "+e.Role+": "+e.Body)
	}
	return recorded
}

const (
	newSession = `>{"jsonrpc":"2.0","id":1,"method":"session/new","params":{"cwd":"/w","mcpServers":[]}}`
	sessionS   = `<{"jsonrpc":"2.0","id":1,"result":{"sessionId":"s"}}`
	prompt     = `>{"jsonrpc":"2.0","id":%d,"method":"session/prompt","params":{"sessionId":"%s","prompt":[{"type":"text","text":"%s"}]}}`
	answered   = `<{"jsonrpc":"2.0","id":%d,"result":{"stopReason":"%s"}}`
	update     = `<{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"%s","update":%s}}`
)

func TestTheTapOnTheMessagesOfATurn(t *testing.T) {
	for name, c := range map[string]struct {
		conversation []string
		want         []string
	}{
		"a tool call still running when its turn is cancelled is recorded with the result that follows": {
			[]string{newSession, sessionS, fmt.Sprintf(prompt, 2, "s", "run the tests"),
				fmt.Sprintf(update, "s", `{"sessionUpdate":"tool_call","toolCallId":"t1","title":"go test","status":"in_progress"}`),
				fmt.Sprintf(answered, 2, "cancelled"),
				fmt.Sprintf(update, "s", `{"sessionUpdate":"tool_call_update","toolCallId":"t1","status":"completed","content":[{"type":"content","content":{"type":"text","text":"3 passed"}}]}`)},
			[]string{"/w s user: run the tests", "/w s tool: go test\n3 passed"},
		},
		"a tool call that never finishes is recorded as far as it got when the next turn begins": {
			[]string{newSession, sessionS, fmt.Sprintf(prompt, 2, "s", "deploy"),
				fmt.Sprintf(update, "s", `{"sessionUpdate":"tool_call","toolCallId":"t1","title":"kubectl apply","status":"pending","rawInput":{"file":"app.yaml"}}`),
				fmt.Sprintf(answered, 2, "end_turn"), fmt.Sprintf(prompt, 3, "s", "and now?")},
			[]string{"/w s user: deploy", "/w s tool: kubectl apply\n{\"file\":\"app.yaml\"}", "/w s user: and now?"},
		},
		"a tool call named only in a permission request, as Codex's plan review is": {
			[]string{newSession, sessionS, fmt.Sprintf(prompt, 2, "s", "plan it"),
				`<{"jsonrpc":"2.0","id":0,"method":"session/request_permission","params":{"sessionId":"s","toolCall":{"toolCallId":"plan","title":"Review the plan","kind":"switch_mode"},"options":[]}}`,
				`>{"jsonrpc":"2.0","id":0,"result":{"outcome":{"outcome":"selected","optionId":"yes"}}}`,
				fmt.Sprintf(update, "s", `{"sessionUpdate":"tool_call_update","toolCallId":"plan","status":"completed","rawOutput":"User approved the plan."}`),
				fmt.Sprintf(answered, 2, "end_turn")},
			[]string{"/w s user: plan it", "/w s tool: Review the plan\n\"User approved the plan.\""},
		},
		"the memory tools' own calls are left out, and a command that mentions one is not": {
			[]string{newSession, sessionS, fmt.Sprintf(prompt, 2, "s", "look"),
				fmt.Sprintf(update, "s", `{"sessionUpdate":"tool_call","toolCallId":"a","title":"memory: sessions_search","status":"completed","rawOutput":"hits"}`),
				fmt.Sprintf(update, "s", `{"sessionUpdate":"tool_call","toolCallId":"b","title":"Reading","status":"completed","rawOutput":"text","_meta":{"claudeCode":{"toolName":"mcp__memory__sessions_read"}}}`),
				fmt.Sprintf(update, "s", `{"sessionUpdate":"tool_call","toolCallId":"c","title":"Query","name":"sessions_query","status":"completed","rawOutput":"rows"}`),
				fmt.Sprintf(update, "s", `{"sessionUpdate":"tool_call","toolCallId":"d","title":"grep -rn sessions_search tools.go","status":"completed","rawOutput":"tools.go:12"}`),
				fmt.Sprintf(answered, 2, "end_turn")},
			[]string{"/w s user: look", "/w s tool: grep -rn sessions_search tools.go\n\"tools.go:12\""},
		},
		"a session keeps its place when loading it again fails": {
			[]string{newSession, sessionS,
				`>{"jsonrpc":"2.0","id":2,"method":"session/load","params":{"sessionId":"s","cwd":"/w","mcpServers":[]}}`,
				`<{"jsonrpc":"2.0","id":2,"error":{"code":-32603,"message":"no such session"}}`,
				fmt.Sprintf(prompt, 3, "s", "still here?"), fmt.Sprintf(update, "s", `{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"yes"}}`), fmt.Sprintf(answered, 3, "end_turn")},
			[]string{"/w s user: still here?", "/w s assistant: yes"},
		},
		"a resumed session's replay is not recorded, and what follows is": {
			[]string{`>{"jsonrpc":"2.0","id":1,"method":"session/resume","params":{"sessionId":"s","cwd":"/w","mcpServers":[]}}`,
				fmt.Sprintf(update, "s", `{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"an old reply"}}`),
				`<{"jsonrpc":"2.0","id":1,"result":{}}`,
				fmt.Sprintf(prompt, 2, "s", "go on"), fmt.Sprintf(answered, 2, "end_turn")},
			[]string{"/w s user: go on"},
		},
		"model-only blocks stay out of a searchable user prompt": {
			[]string{newSession, sessionS,
				`>{"jsonrpc":"2.0","id":2,"method":"session/prompt","params":{"sessionId":"s","prompt":[{"type":"text","text":"state","annotations":{"audience":["assistant"]}},{"type":"text","text":"continue"},{"type":"text","text":"shared","annotations":{"audience":["assistant","user"]}},{"type":"text","text":"reminder","annotations":{"audience":["assistant"]}}]}}`,
				fmt.Sprintf(answered, 2, "end_turn")},
			[]string{"/w s user: continue\nshared"},
		},
		"model-only blocks in incoming user chunks are not user speech": {
			[]string{newSession, sessionS,
				fmt.Sprintf(update, "s", `{"sessionUpdate":"user_message_chunk","content":{"type":"text","text":"continue"}}`),
				fmt.Sprintf(update, "s", `{"sessionUpdate":"user_message_chunk","content":{"type":"text","text":"state","annotations":{"audience":["assistant"]}}}`),
				fmt.Sprintf(update, "s", `{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"reply","annotations":{"audience":["assistant"]}}}`)},
			[]string{"/w s user: continue", "/w s assistant: reply"},
		},
		"a fork is in its parent's working directory": {
			[]string{newSession, sessionS,
				`>{"jsonrpc":"2.0","id":2,"method":"session/fork","params":{"sessionId":"s"}}`, `<{"jsonrpc":"2.0","id":2,"result":{"sessionId":"f"}}`,
				fmt.Sprintf(prompt, 3, "f", "another way"), fmt.Sprintf(answered, 3, "end_turn")},
			[]string{"/w f user: another way"},
		},
		"a file the agent read through the client is recorded with its text, and its id answers no request of the client's": {
			[]string{newSession, sessionS, fmt.Sprintf(prompt, 2, "s", "read it"),
				`<{"jsonrpc":"2.0","id":2,"method":"fs/read_text_file","params":{"sessionId":"s","path":"/w/a.txt"}}`,
				`>{"jsonrpc":"2.0","id":2,"result":{"content":"the gate code is Marrowfield"}}`,
				fmt.Sprintf(update, "s", `{"sessionUpdate":"tool_call","toolCallId":"t1","title":"Read a.txt","status":"completed"}`),
				fmt.Sprintf(update, "s", `{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"done"}}`), fmt.Sprintf(answered, 2, "end_turn")},
			[]string{"/w s user: read it", "/w s tool: Read /w/a.txt\nthe gate code is Marrowfield", "/w s tool: Read a.txt", "/w s assistant: done"},
		},
		"a file read that fails records nothing": {
			[]string{newSession, sessionS, fmt.Sprintf(prompt, 2, "s", "read it"),
				`<{"jsonrpc":"2.0","id":2,"method":"fs/read_text_file","params":{"sessionId":"s","path":"/w/gone.txt"}}`,
				`>{"jsonrpc":"2.0","id":2,"error":{"code":-32603,"message":"no such file"}}`, fmt.Sprintf(answered, 2, "end_turn")},
			[]string{"/w s user: read it"},
		},
		"a prompt that is only an image is a turn": {
			[]string{newSession, sessionS,
				`>{"jsonrpc":"2.0","id":2,"method":"session/prompt","params":{"sessionId":"s","prompt":[{"type":"image","mimeType":"image/png","data":"iVBORw0KGgo="}]}}`,
				fmt.Sprintf(answered, 2, "end_turn")},
			[]string{"/w s user: [image image/png]"},
		},
		"a session is recorded under the agent's name": {
			[]string{`>{"jsonrpc":"2.0","id":0,"method":"initialize","params":{"protocolVersion":1}}`,
				`<{"jsonrpc":"2.0","id":0,"result":{"protocolVersion":1,"agentInfo":{"name":"codex-acp","version":"2"}}}`,
				newSession, sessionS, fmt.Sprintf(prompt, 2, "s", "hello"), fmt.Sprintf(answered, 2, "end_turn")},
			[]string{"/w codex-acp/s user: hello"},
		},
	} {
		if got := play(t, c.conversation...); !slices.Equal(got, c.want) {
			t.Errorf("%s:\n got %q\nwant %q", name, got, c.want)
		}
	}
}

// A journal that does not answer holds back neither the stream nor, once its context is cancelled,
// Close.
func TestAStoppedJournalHoldsNothingBack(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	tap := &memory.Tap{Journal: stopped{}, Context: ctx, OnError: func(error) {}}
	toAgent := tap.ToAgent(io.Discard)
	fmt.Fprintln(toAgent, newSession[1:])
	agent := tap.FromAgent(strings.NewReader(sessionS[1:] + "\n"))
	io.Copy(io.Discard, agent)
	written := make(chan struct{})
	go func() {
		for i := range 5000 {
			fmt.Fprintf(toAgent, prompt[1:]+"\n", i+2, "s", "hello")
		}
		close(written)
	}()
	select {
	case <-written:
	case <-time.After(5 * time.Second):
		t.Fatal("the stream waited for the journal")
	}
	cancel()
	closed := make(chan struct{})
	go func() { tap.Close(); close(closed) }()
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("Close waited for the journal after its context was cancelled")
	}
}

type stopped struct{ memory.Journal }

func (stopped) Append(ctx context.Context, e memory.Entry) (memory.Entry, error) {
	<-ctx.Done()
	return e, ctx.Err()
}

// Record runs an agent, here this test binary playing one, and returns when it has gone: because
// its client ended, because nobody reads it any more, or because the context was cancelled, with
// what was said until then recorded.
func TestRecord(t *testing.T) {
	switch os.Getenv("ACP_MEMORY_TEST_AGENT") {
	case "scripted": // opens session s, answers each prompt with one line, and leaves when its client does
		in := bufio.NewScanner(os.Stdin)
		for in.Scan() {
			if strings.Contains(in.Text(), `"session/new"`) {
				fmt.Println(sessionS[1:])
			} else {
				fmt.Printf(update[1:]+"\n", "s", `{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"All done."}}`)
				fmt.Printf(answered[1:]+"\n", 2, "end_turn")
			}
		}
		return
	case "talkative": // answers a session, then talks until it is killed
		fmt.Println(sessionS[1:])
		for {
			if _, err := fmt.Printf(update[1:]+"\n", "s", `{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"and "}}`); err != nil {
				return
			}
			time.Sleep(time.Millisecond)
		}
	}
	agent := []string{os.Args[0], "-test.run=TestRecord"}
	finished := func(run func() error) error {
		t.Helper()
		done := make(chan error, 1)
		go func() { done <- run() }()
		select {
		case err := <-done:
			return err
		case <-time.After(10 * time.Second):
			t.Fatal("Record did not return")
			return nil
		}
	}

	t.Setenv("ACP_MEMORY_TEST_AGENT", "scripted")
	j := &inMemory{}
	// A client has the session's id from the agent's answer before it prompts.
	in := io.MultiReader(strings.NewReader(newSession[1:]+"\n"), later{strings.NewReader(fmt.Sprintf(prompt[1:], 2, "s", "hello") + "\n")})
	var out strings.Builder
	if err := finished(func() error { return memory.Record(t.Context(), j, agent, in, &out, os.Stderr) }); err != nil {
		t.Fatal(err)
	}
	if len(j.entries) != 2 || !strings.Contains(out.String(), "All done.") {
		t.Fatalf("the client ended: %d entries, and the client read %q", len(j.entries), out.String())
	}

	t.Setenv("ACP_MEMORY_TEST_AGENT", "talkative")
	hold, release := io.Pipe() // a client that never ends
	defer release.Close()
	if err := finished(func() error { return memory.Record(t.Context(), &inMemory{}, agent, hold, refuses{}, os.Stderr) }); err == nil {
		t.Fatal("nobody read the agent, and Record reported no error")
	}

	j = &inMemory{}
	ctx, cancel := context.WithCancel(t.Context())
	go func() {
		time.Sleep(300 * time.Millisecond)
		cancel()
	}()
	finished(func() error {
		return memory.Record(ctx, j, agent, io.MultiReader(strings.NewReader(newSession[1:]+"\n"), hold), io.Discard, os.Stderr)
	})
	if len(j.entries) != 1 || !strings.HasPrefix(j.entries[0].Body, "and and ") {
		t.Fatalf("cancelled mid-reply: recorded %+v", j.entries)
	}
}

// later is a reader whose first read comes a moment after it is asked for.
type later struct{ io.Reader }

func (l later) Read(p []byte) (int, error) {
	time.Sleep(200 * time.Millisecond)
	return l.Reader.Read(p)
}

type refuses struct{}

func (refuses) Write([]byte) (int, error) { return 0, errors.New("closed") }

// Two agents that give their sessions the same id share a journal, and deleting one session leaves
// the other's: whether they name themselves in initialize, or the host names them on the tap.
func TestTwoAgentsWithTheSameSessionID(t *testing.T) {
	for _, c := range []struct {
		name              string
		first, second     string // the agent's own name, "" for none
		firstTap, second2 string // the name the host gives the tap
		want              string // the first agent's session as recorded
	}{
		{"they name themselves", "claude-agent-acp", "codex-acp", "", "", "claude-agent-acp/s"},
		{"the host names them", "", "", "claude-agent-acp --flag", "codex-acp", "claude-agent-acp --flag/s"},
		{"their own name comes first", "claude-agent-acp", "", "host-name", "codex-acp", "claude-agent-acp/s"},
	} {
		j := &inMemory{}
		harness := func(own, host string, deletes bool) {
			tap := &memory.Tap{Journal: j, Agent: host, OnError: func(err error) { t.Error(err) }}
			toAgent, fromAgent := tap.ToAgent(io.Discard), &lines{}
			agent := tap.FromAgent(fromAgent)
			say := func(message string) {
				if message[0] == '>' {
					fmt.Fprintln(toAgent, message[1:])
					return
				}
				fromAgent.data = append(fromAgent.data, message[1:]+"\n"...)
				for buf := make([]byte, 4096); len(fromAgent.data) > 0; {
					agent.Read(buf)
				}
			}
			info := ""
			if own != "" {
				info = `,"agentInfo":{"name":"` + own + `","version":"1"}`
			}
			for _, m := range []string{`>{"jsonrpc":"2.0","id":0,"method":"initialize","params":{"protocolVersion":1}}`,
				`<{"jsonrpc":"2.0","id":0,"result":{"protocolVersion":1,"agentCapabilities":{}` + info + `}}`,
				newSession, sessionS, fmt.Sprintf(prompt, 2, "s", "hello"), fmt.Sprintf(answered, 2, "end_turn")} {
				say(m)
			}
			if deletes {
				say(`>{"jsonrpc":"2.0","id":3,"method":"session/delete","params":{"sessionId":"s"}}`)
				say(`<{"jsonrpc":"2.0","id":3,"result":{}}`)
			}
			tap.Close()
		}
		harness(c.first, c.firstTap, false)
		harness(c.second, c.second2, true)
		if len(j.entries) != 1 || j.entries[0].Session != c.want {
			t.Errorf("%s: after the second agent deleted its session: %+v", c.name, j.entries)
		}
	}
}
