package memory

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"regexp"
	"strings"
	"sync"
	"time"
)

// Tap records an ACP connection without changing it. Wrap the stream to the agent with ToAgent and
// the stream from it with FromAgent, before handing them to the ACP SDK. Every byte passes through
// as it was and when it was: the lines are copied to a queue and read on the side, so a journal
// that is slow, or stopped, holds nothing back. Close it when the connection ends.
//
// The ACP messages it reads are initialize, session/new, session/load, session/resume,
// session/fork, session/prompt, session/delete, session/update, session/request_permission and
// fs/read_text_file (agentclientprotocol.com/protocol/v1).
type Tap struct {
	Journal Recorder
	// Agent names the agent's sessions when it gives no name of its own in initialize (ACP's
	// agentInfo is optional). Sessions are recorded under the name, so two agents that give their
	// sessions the same id never mix: a host that runs more than one agent on a journal sets it to
	// something stable for each, such as its command.
	Agent string
	// Context is passed to every journal call, so the host's principal travels with it, and
	// cancelling it lets Close return when the journal does not answer. The default is
	// context.Background().
	Context context.Context
	OnError func(error)      // a journal failure; the default logs it
	Now     func() time.Time // the clock; the default is time.Now

	once     sync.Once
	mu       sync.Mutex // guards queue and closed
	ready    *sync.Cond
	queue    []line
	closed   bool
	done     chan struct{}
	sessions map[string]*session
	pending  map[string]request  // the client's requests awaiting the agent's answer, by JSON-RPC id
	reads    map[string]fileRead // the agent's file reads awaiting the client's answer, by JSON-RPC id
	agent    string              // the agent's name, from its answer to initialize
}

// fileRead is an agent's fs/read_text_file: the client answers with the file's text, which may be
// the only place it crosses ACP.
type fileRead struct {
	session *session
	path    string
	raw     []byte
}

type line struct {
	toAgent bool
	data    []byte
}

type request struct {
	method, session, cwd string
	opened               bool // session/load made the session, and removes it again if it fails
}

type session struct {
	id, cwd  string // id is the session as recorded, under the agent's name
	loading  bool   // session/load replays the history as session/update; that is not new evidence
	prompted bool   // this client sent the prompts, so the agent's user_message_chunks are echoes
	role     string
	text     strings.Builder
	raw      [][]byte
	tools    map[string]*toolCall
	order    []string
	finished map[string]bool
}

type toolCall struct {
	Title     string          `json:"title"`
	Status    string          `json:"status"`
	RawInput  json.RawMessage `json:"rawInput"`
	RawOutput json.RawMessage `json:"rawOutput"`
	Content   json.RawMessage `json:"content"`
	raw       [][]byte
	own       bool
}

// The memory tools' own calls are left out, or every search would find the searches before it. A
// harness names an MCP tool in a call's title, alone or after its server ("memory: sessions_search",
// "mcp__memory__sessions_search"): the name has to end the title, so that a command which only
// mentions a tool is still recorded.
var ownTool = regexp.MustCompile(`(^|[^A-Za-z0-9])sessions_(list|search|read|query)$`)

func (t *Tap) start() {
	t.once.Do(func() {
		t.ready = sync.NewCond(&t.mu)
		t.done = make(chan struct{})
		t.sessions = map[string]*session{}
		t.pending = map[string]request{}
		t.reads = map[string]fileRead{}
		go func() {
			defer close(t.done)
			for {
				t.mu.Lock()
				for len(t.queue) == 0 && !t.closed {
					t.ready.Wait()
				}
				lines := t.queue
				t.queue = nil
				t.mu.Unlock()
				if len(lines) == 0 {
					break // closed, and nothing left
				}
				for _, l := range lines {
					t.observe(l)
				}
			}
			for _, s := range t.sessions {
				t.flush(s)
			}
		}()
	})
}

// send queues a line for the journal, without waiting for it. A stream that outlives Close still
// passes through, unrecorded.
func (t *Tap) send(l line) {
	t.mu.Lock()
	if !t.closed {
		t.queue = append(t.queue, l)
		t.ready.Signal()
	}
	t.mu.Unlock()
}

// ToAgent wraps the writer that carries the client's messages to the agent.
func (t *Tap) ToAgent(w io.Writer) io.Writer {
	t.start()
	return &tee{w: w, tap: t, toAgent: true}
}

// FromAgent wraps the reader that carries the agent's messages to the client.
func (t *Tap) FromAgent(r io.Reader) io.Reader {
	t.start()
	return &tee{r: r, tap: t}
}

// Close writes what is still being streamed and waits for the journal to have it. It may be called
// more than once.
func (t *Tap) Close() error {
	t.start()
	t.mu.Lock()
	t.closed = true
	t.ready.Signal()
	t.mu.Unlock()
	<-t.done
	return nil
}

type tee struct {
	w       io.Writer
	r       io.Reader
	tap     *Tap
	toAgent bool
	buf     []byte
}

func (t *tee) Write(p []byte) (int, error) {
	// Observed before it is sent: the agent may answer before Write returns, and the journal keeps
	// the order of the conversation.
	t.feed(p)
	return t.w.Write(p)
}

func (t *tee) Read(p []byte) (int, error) {
	n, err := t.r.Read(p)
	t.feed(p[:n])
	return n, err
}

func (t *tee) feed(p []byte) {
	t.buf = append(t.buf, p...)
	for {
		i := bytes.IndexByte(t.buf, '\n')
		if i < 0 {
			return
		}
		if l := bytes.TrimSpace(t.buf[:i]); len(l) > 0 {
			t.tap.send(line{t.toAgent, bytes.Clone(l)})
		}
		t.buf = t.buf[i+1:]
	}
}

type packet struct {
	ID     json.RawMessage `json:"id"`
	Method string          `json:"method"`
	Params json.RawMessage `json:"params"`
	Result json.RawMessage `json:"result"`
	Error  json.RawMessage `json:"error"`
}

func (t *Tap) observe(l line) {
	var p packet
	if json.Unmarshal(l.data, &p) != nil {
		return
	}
	if l.toAgent {
		t.fromClient(p, l.data)
	} else {
		t.fromAgent(p, l.data)
	}
}

func (t *Tap) fromClient(p packet, raw []byte) {
	if len(p.ID) == 0 {
		return
	}
	if p.Method == "" { // the client's answer to a request of the agent's
		if read, ok := t.reads[string(p.ID)]; ok {
			delete(t.reads, string(p.ID))
			var result struct {
				Content string `json:"content"`
			}
			if json.Unmarshal(p.Result, &result) == nil && !present(p.Error) && result.Content != "" {
				t.flushMessage(read.session)
				t.append(read.session, "tool", "Read "+read.path+"\n"+result.Content, [][]byte{read.raw, raw})
			}
		}
		return
	}
	var params struct {
		SessionID string          `json:"sessionId"`
		Cwd       string          `json:"cwd"`
		Prompt    json.RawMessage `json:"prompt"`
	}
	json.Unmarshal(p.Params, &params)
	req := request{method: p.Method, session: params.SessionID, cwd: params.Cwd}
	switch p.Method {
	case "initialize", "session/new":
	case "session/fork":
		if parent := t.sessions[params.SessionID]; req.cwd == "" && parent != nil {
			req.cwd = parent.cwd
		}
	case "session/load", "session/resume":
		if params.SessionID == "" || params.Cwd == "" {
			return
		}
		s := t.sessions[params.SessionID]
		if s == nil { // after a restart; a session this tap already has keeps what it knows of it
			s, req.opened = t.session(params.SessionID, params.Cwd), true
		}
		s.loading = true
	case "session/prompt":
		s := t.sessions[params.SessionID]
		if s == nil {
			return // a session this tap did not see begin: its working directory is unknown
		}
		t.flush(s) // a tool call the last turn left unfinished is recorded as far as it got
		s.prompted = true
		t.append(s, "user", blocksText(params.Prompt, "user"), [][]byte{raw})
	case "session/delete":
	default:
		return
	}
	t.pending[string(p.ID)] = req
}

func (t *Tap) fromAgent(p packet, raw []byte) {
	switch p.Method {
	case "session/update":
		t.update(p.Params, raw)
		return
	case "fs/read_text_file":
		var read struct {
			SessionID string `json:"sessionId"`
			Path      string `json:"path"`
		}
		json.Unmarshal(p.Params, &read)
		if s := t.sessions[read.SessionID]; s != nil && !s.loading && len(p.ID) > 0 {
			t.reads[string(p.ID)] = fileRead{session: s, path: read.Path, raw: raw}
		}
		return
	case "session/request_permission":
		// ACP: the request carries the tool call's details as a ToolCallUpdate, and for some agents
		// (Codex's plan review) it is the only message that does.
		var ask struct {
			SessionID string          `json:"sessionId"`
			ToolCall  json.RawMessage `json:"toolCall"`
		}
		json.Unmarshal(p.Params, &ask)
		if s := t.sessions[ask.SessionID]; s != nil && !s.loading && present(ask.ToolCall) {
			t.toolUpdate(s, ask.ToolCall, raw)
		}
		return
	}
	if p.Method != "" || len(p.ID) == 0 {
		return // the agent's own requests share the id space; only its answers are matched
	}
	req, ok := t.pending[string(p.ID)]
	if !ok {
		return
	}
	delete(t.pending, string(p.ID))
	failed := present(p.Error)
	switch req.method {
	case "initialize":
		var result struct {
			AgentInfo struct {
				Name string `json:"name"`
			} `json:"agentInfo"`
		}
		json.Unmarshal(p.Result, &result)
		t.agent = result.AgentInfo.Name
	case "session/new", "session/fork":
		var result struct {
			SessionID string `json:"sessionId"`
		}
		json.Unmarshal(p.Result, &result)
		if !failed && result.SessionID != "" && req.cwd != "" {
			t.session(result.SessionID, req.cwd)
		}
	case "session/load", "session/resume":
		if s := t.sessions[req.session]; s != nil {
			s.loading = false
			if failed && req.opened {
				delete(t.sessions, req.session)
			}
		}
	case "session/prompt":
		// The turn is over for the reply. A tool call still running stays open: its result may come
		// after the turn (a cancelled turn's does), and is recorded when it does.
		if s := t.sessions[req.session]; s != nil {
			t.flushMessage(s)
		}
	case "session/delete":
		if s := t.sessions[req.session]; s != nil && !failed {
			delete(t.sessions, req.session)
			if err := t.Journal.Forget(t.context(), s.cwd, s.id); err != nil {
				t.fail(err)
			}
		}
	}
}

func (t *Tap) update(params json.RawMessage, raw []byte) {
	var n struct {
		SessionID string          `json:"sessionId"`
		Update    json.RawMessage `json:"update"`
	}
	json.Unmarshal(params, &n)
	var u struct {
		Kind    string          `json:"sessionUpdate"`
		Content json.RawMessage `json:"content"`
	}
	json.Unmarshal(n.Update, &u)
	s := t.sessions[n.SessionID]
	if s == nil || s.loading {
		return
	}
	switch u.Kind {
	case "agent_message_chunk", "user_message_chunk":
		role := "assistant"
		if u.Kind == "user_message_chunk" {
			if s.prompted {
				return
			}
			role = "user"
		}
		if s.role != role {
			t.flushMessage(s)
			s.role = role
		}
		s.text.WriteString(blocksText(u.Content, role))
		s.raw = append(s.raw, raw)
	case "tool_call", "tool_call_update":
		t.toolUpdate(s, n.Update, raw)
	}
}

// toolUpdate folds one ToolCall or ToolCallUpdate into the call it names, and records the call once
// it has completed or failed. An update that follows is not recorded.
func (t *Tap) toolUpdate(s *session, update json.RawMessage, raw []byte) {
	var next struct {
		toolCall
		ToolCallID string `json:"toolCallId"`
		Name       string `json:"name"`
		Meta       any    `json:"_meta"`
	}
	json.Unmarshal(update, &next)
	id := next.ToolCallID
	if id == "" || s.finished[id] {
		return
	}
	t.flushMessage(s)
	call := s.tools[id]
	if call == nil {
		call = &toolCall{}
		s.tools[id] = call
		s.order = append(s.order, id)
	}
	// ACP: a field an update leaves out keeps its earlier value, and one it gives replaces it.
	if next.Title != "" {
		call.Title = next.Title
	}
	if next.Status != "" {
		call.Status = next.Status
	}
	if present(next.RawInput) {
		call.RawInput = next.RawInput
	}
	if present(next.RawOutput) {
		call.RawOutput = next.RawOutput
	}
	if present(next.Content) {
		call.Content = next.Content
	}
	call.own = call.own || ownTool.MatchString(strings.TrimSpace(call.Title)) || ownTool.MatchString(next.Name) || ownTool.MatchString(toolName(next.Meta))
	call.raw = append(call.raw, raw)
	if call.Status == "completed" || call.Status == "failed" {
		t.flushTool(s, id)
	}
}

// toolName is the tool a harness names in a call's _meta, as Claude Code's adapter does
// (_meta.claudeCode.toolName), or "".
func toolName(meta any) string {
	fields, _ := meta.(map[string]any)
	for key, value := range fields {
		if name, ok := value.(string); ok && key == "toolName" {
			return name
		}
		if name := toolName(value); name != "" {
			return name
		}
	}
	return ""
}

// session starts following a session. It is recorded under the agent's name, its own or Tap.Agent,
// and its id, as two agents that share a journal may give their sessions the same id.
func (t *Tap) session(id, cwd string) *session {
	key := id
	if name := cmp.Or(t.agent, t.Agent); name != "" {
		key = name + "/" + id
	}
	s := &session{id: key, cwd: cwd, tools: map[string]*toolCall{}, finished: map[string]bool{}}
	t.sessions[id] = s
	return s
}

func (t *Tap) flush(s *session) {
	t.flushMessage(s)
	for _, id := range append([]string(nil), s.order...) {
		t.flushTool(s, id)
	}
}

func (t *Tap) flushMessage(s *session) {
	if s.role != "" {
		t.append(s, s.role, s.text.String(), s.raw)
	}
	s.role, s.raw = "", nil
	s.text.Reset()
}

func (t *Tap) flushTool(s *session, id string) {
	call := s.tools[id]
	delete(s.tools, id)
	s.finished[id] = true
	for i, v := range s.order {
		if v == id {
			s.order = append(s.order[:i], s.order[i+1:]...)
			break
		}
	}
	if call == nil || call.own {
		return
	}
	out := blocksText(call.Content, "tool")
	if out == "" && present(call.RawOutput) {
		out = string(call.RawOutput)
	}
	body := call.Title
	if present(call.RawInput) {
		body += "\n" + string(call.RawInput)
	}
	if out != "" {
		body += "\n" + out
	}
	t.append(s, "tool", body, call.raw)
}

func (t *Tap) append(s *session, role, body string, raw [][]byte) {
	if strings.TrimSpace(body) == "" {
		return
	}
	now := time.Now
	if t.Now != nil {
		now = t.Now
	}
	record := "[" + string(bytes.Join(raw, []byte(","))) + "]"
	if _, err := t.Journal.Append(t.context(), Entry{Cwd: s.cwd, Session: s.id, Role: role, Body: body, Record: record, Time: now()}); err != nil {
		t.fail(err)
	}
}

func (t *Tap) context() context.Context {
	if t.Context != nil {
		return t.Context
	}
	return context.Background()
}

func (t *Tap) fail(err error) {
	if t.OnError != nil {
		t.OnError(err)
		return
	}
	slog.Error("acp-memory: the journal refused an entry", "err", err)
}

func present(v json.RawMessage) bool { return len(v) > 0 && string(v) != "null" }

// blocksText is the text of ACP content: one ContentBlock, a list of them, or a tool call's content,
// whose items wrap a block as {"type":"content","content":{...}}. A diff is kept as its JSON.
func blocksText(v json.RawMessage, role string) string {
	v = bytes.TrimSpace(v)
	if len(v) == 0 {
		return ""
	}
	if v[0] == '[' {
		var items []json.RawMessage
		json.Unmarshal(v, &items)
		var parts []string
		for _, item := range items {
			if s := blocksText(item, role); s != "" {
				parts = append(parts, s)
			}
		}
		return strings.Join(parts, "\n")
	}
	var b struct {
		Type     string          `json:"type"`
		Text     string          `json:"text"`
		Content  json.RawMessage `json:"content"`
		MimeType string          `json:"mimeType"`
		Name     string          `json:"name"`
		URI      string          `json:"uri"`
		Resource struct {
			Text string `json:"text"`
		} `json:"resource"`
		Annotations struct {
			Audience []string `json:"audience"`
		} `json:"annotations"`
	}
	if json.Unmarshal(v, &b) != nil {
		return ""
	}
	// A host may add context addressed only to the assistant. Preserve the
	// original packet in Record without indexing that context as user speech.
	if a := b.Annotations.Audience; role == "user" && len(a) == 1 && a[0] == "assistant" {
		return ""
	}
	switch b.Type {
	case "text":
		return b.Text
	case "image", "audio": // not searchable, but a turn that holds only one is still a turn
		return "[" + b.Type + " " + b.MimeType + "]"
	case "resource_link":
		return b.Name + " " + b.URI
	case "content":
		return blocksText(b.Content, role)
	case "resource":
		return b.Resource.Text
	case "diff":
		return string(v)
	}
	return ""
}
