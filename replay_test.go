package memory_test

import (
	"bufio"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	memory "github.com/Lakeshore-Labs/acp-memory"
)

// Every recording of a real harness (Claude Code's adapter, Codex's, Pi Durable) is sent through a
// tap, and the journal is checked against what the recording itself says: each prompt is a user
// entry, the assistant entries are the streamed reply and nothing else, every finished tool call is
// an entry, and a replayed history adds nothing. The recordings are harness-ui's traffic/*/acp.jsonl.
func TestRealHarnessRecordings(t *testing.T) {
	dir := os.Getenv("ACP_MEMORY_TRAFFIC")
	if dir == "" {
		t.Skip("set ACP_MEMORY_TRAFFIC to harness-ui's traffic directory")
	}
	files, _ := filepath.Glob(filepath.Join(dir, "*", "acp.jsonl"))
	if len(files) == 0 {
		t.Fatal("no recordings in " + dir)
	}
	for _, file := range files {
		t.Run(filepath.Base(filepath.Dir(file)), func(t *testing.T) { replay(t, file) })
	}
}

type recorded struct {
	Dir string          `json:"dir"`
	Msg json.RawMessage `json:"msg"`
}

type wire struct {
	ID     json.RawMessage `json:"id"`
	Method string          `json:"method"`
	Result json.RawMessage `json:"result"`
	Error  json.RawMessage `json:"error"`
	Params struct {
		SessionID string            `json:"sessionId"`
		Cwd       string            `json:"cwd"`
		Prompt    []json.RawMessage `json:"prompt"`
		ToolCall  struct {
			ToolCallID string `json:"toolCallId"`
		} `json:"toolCall"`
		Update struct {
			Kind       string          `json:"sessionUpdate"`
			ToolCallID string          `json:"toolCallId"`
			Status     string          `json:"status"`
			Content    json.RawMessage `json:"content"` // a block in a message chunk, a list in a tool call
		} `json:"update"`
	} `json:"params"`
}

func replay(t *testing.T, file string) {
	j := &inMemory{}
	tap := &memory.Tap{Journal: j, OnError: func(err error) { t.Error(err) }}
	toAgent, fromAgent := tap.ToAgent(discard{}), &lines{}
	agent := tap.FromAgent(fromAgent)

	// What the recording says should be remembered, worked out apart from the tap.
	type expected struct {
		cwd               string
		prompts           []string
		promptRecords     []string
		reply             strings.Builder
		finished          map[string]bool
		loading, prompted bool
	}
	sessions := map[string]*expected{}
	pending := map[string]wire{}
	f, err := os.Open(file)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	in := bufio.NewScanner(f)
	in.Buffer(nil, 1<<26)
	buf := make([]byte, 1<<16)
	for in.Scan() {
		var r recorded
		var m wire
		if err := json.Unmarshal(in.Bytes(), &r); err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(r.Msg, &m); err != nil {
			t.Fatal(err)
		}
		// One JSON-RPC message a line, as ACP's stdio transport sends it.
		var compact strings.Builder
		json.NewEncoder(&compact).Encode(r.Msg)
		if r.Dir == "c2a" {
			toAgent.Write([]byte(compact.String()))
			if m.Method != "" && len(m.ID) > 0 {
				pending[string(m.ID)] = m
			}
			switch s := sessions[m.Params.SessionID]; {
			case m.Method == "session/load" || m.Method == "session/resume":
				sessions[m.Params.SessionID] = &expected{cwd: m.Params.Cwd, loading: true, finished: map[string]bool{}}
			case m.Method == "session/prompt" && s != nil:
				s.prompted = true
				var texts []string
				for _, block := range m.Params.Prompt {
					if text := contentText(block, "user"); text != "" {
						texts = append(texts, text)
					}
				}
				if text := strings.Join(texts, "\n"); strings.TrimSpace(text) != "" {
					s.prompts = append(s.prompts, text)
					s.promptRecords = append(s.promptRecords, "["+strings.TrimSpace(compact.String())+"]")
				}
			}
			continue
		}
		fromAgent.data = append(fromAgent.data, compact.String()...)
		for len(fromAgent.data) > 0 {
			agent.Read(buf)
		}
		if m.Method == "" && len(m.ID) > 0 {
			req, ok := pending[string(m.ID)]
			delete(pending, string(m.ID))
			failed := len(m.Error) > 0
			var result struct{ SessionID string }
			json.Unmarshal(m.Result, &result)
			switch {
			case !ok:
			case (req.Method == "session/new" || req.Method == "session/fork") && !failed && result.SessionID != "":
				cwd := req.Params.Cwd
				if parent := sessions[req.Params.SessionID]; cwd == "" && parent != nil {
					cwd = parent.cwd
				}
				sessions[result.SessionID] = &expected{cwd: cwd, finished: map[string]bool{}}
			case req.Method == "session/load" || req.Method == "session/resume":
				if failed {
					delete(sessions, req.Params.SessionID)
				} else {
					sessions[req.Params.SessionID].loading = false
				}
			case req.Method == "session/delete" && !failed:
				delete(sessions, req.Params.SessionID)
			}
			continue
		}
		s := sessions[m.Params.SessionID]
		if s == nil || s.loading {
			continue
		}
		if m.Method == "session/request_permission" && m.Params.ToolCall.ToolCallID != "" {
			s.finished[m.Params.ToolCall.ToolCallID] = true
		}
		if m.Method != "session/update" {
			continue
		}
		switch u := m.Params.Update; u.Kind {
		case "agent_message_chunk":
			s.reply.WriteString(contentText(u.Content, "assistant"))
		case "tool_call":
			s.finished[u.ToolCallID] = true
		}
	}
	tap.Close()

	for id, want := range sessions {
		entries, err := j.Entries(t.Context(), want.cwd)
		if err != nil {
			t.Fatal(err)
		}
		var prompts, promptRecords []string
		var reply strings.Builder
		tools := 0
		for _, e := range entries {
			if e.Session != id && !strings.HasSuffix(e.Session, "/"+id) {
				continue
			}
			var record []json.RawMessage
			if json.Unmarshal([]byte(e.Record), &record) != nil || len(record) == 0 {
				t.Errorf("entry %d's record is not a list of messages: %.80s", e.ID, e.Record)
			}
			switch e.Role {
			case "user":
				prompts = append(prompts, e.Body)
				promptRecords = append(promptRecords, e.Record)
			case "assistant":
				reply.WriteString(e.Body)
			case "tool":
				tools++
			}
		}
		if strings.Join(prompts, "\x00") != strings.Join(want.prompts, "\x00") {
			t.Errorf("session %s prompts:\n got %q\nwant %q", id, prompts, want.prompts)
		}
		if !slices.Equal(promptRecords, want.promptRecords) {
			t.Errorf("session %s: the user records differ from the original prompt packets", id)
		}
		if reply.String() != want.reply.String() {
			t.Errorf("session %s reply:\n got %q\nwant %q", id, reply.String(), want.reply.String())
		}
		if tools != len(want.finished) {
			t.Errorf("session %s: %d tool entries for %d tool calls", id, tools, len(want.finished))
		}
	}
}

type discard struct{}

func (discard) Write(p []byte) (int, error) { return len(p), nil }

type lines struct{ data []byte }

func (l *lines) Read(p []byte) (int, error) {
	n := copy(p, l.data)
	l.data = l.data[n:]
	return n, nil
}

// However the bytes are cut into reads and writes, the journal is the same, and a stream that is
// still written to after Close passes through.
func TestTheTapIsIndifferentToHowTheStreamIsCut(t *testing.T) {
	message := `{"jsonrpc":"2.0","id":1,"method":"session/new","params":{"cwd":"/w","mcpServers":[]}}` + "\n"
	answer := `{"jsonrpc":"2.0","id":1,"result":{"sessionId":"s"}}` + "\n" +
		`{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"Héllo, wörld — 你好."}}}}` + "\n"
	for _, size := range []int{1, 3, 7, 1 << 20} {
		j := &inMemory{}
		tap := &memory.Tap{Journal: j, OnError: func(err error) { t.Error(err) }}
		out := &strings.Builder{}
		w, r := tap.ToAgent(out), tap.FromAgent(strings.NewReader(answer))
		for rest := message; len(rest) > 0; rest = rest[min(size, len(rest)):] {
			w.Write([]byte(rest[:min(size, len(rest))]))
		}
		var got strings.Builder
		buf := make([]byte, size)
		for {
			n, err := r.Read(buf)
			got.Write(buf[:n])
			if err != nil {
				break
			}
		}
		tap.Close()
		tap.Close()
		w.Write([]byte(message))
		entries, _ := j.Entries(t.Context(), "/w")
		if len(entries) != 1 || entries[0].Body != "Héllo, wörld — 你好." || out.String() != message+message || got.String() != answer {
			t.Errorf("in pieces of %d bytes: %+v", size, entries)
		}
	}
}

// inMemory is the least a journal can be: the recorder's tests need only what was appended.
type inMemory struct {
	memory.Journal
	mu      sync.Mutex
	entries []memory.Entry
}

func (j *inMemory) Append(_ context.Context, e memory.Entry) (memory.Entry, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	e.ID = int64(len(j.entries) + 1)
	for _, f := range j.entries {
		if f.Cwd == e.Cwd && f.Session == e.Session {
			e.Seq++
		}
	}
	j.entries = append(j.entries, e)
	return e, nil
}

func (j *inMemory) Entries(_ context.Context, cwd string) ([]memory.Entry, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	var out []memory.Entry
	for _, e := range j.entries {
		if e.Cwd == cwd {
			out = append(out, e)
		}
	}
	return out, nil
}

func (j *inMemory) Forget(_ context.Context, cwd, session string) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.entries = slices.DeleteFunc(j.entries, func(e memory.Entry) bool { return e.Cwd == cwd && e.Session == session })
	return nil
}

// contentText is what a ContentBlock adds to a turn: its text, an image's or audio's kind, and a
// link's name and address.
func contentText(block json.RawMessage, role string) string {
	var b struct {
		Type, Text, MimeType, Name, URI string
		Annotations                     struct{ Audience []string }
	}
	json.Unmarshal(block, &b)
	if role == "user" && slices.Equal(b.Annotations.Audience, []string{"assistant"}) {
		return ""
	}
	switch b.Type {
	case "text":
		return b.Text
	case "image", "audio":
		return "[" + b.Type + " " + b.MimeType + "]"
	case "resource_link":
		return b.Name + " " + b.URI
	}
	return ""
}
