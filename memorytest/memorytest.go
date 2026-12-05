// Package memorytest is the test every [memory.Journal] must pass, and the helpers its own tests
// use. An adapter's test opens its journal and calls [Run].
package memorytest

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"
	"time"

	memory "github.com/Lakeshore-Labs/acp-memory"
	acp "github.com/coder/acp-go-sdk"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// Run puts j through what a journal is for: the ACP SDK's client talks to a scripted agent through
// a tap, and a later session lists, searches and reads what was said, ranked by BM25. The journal's
// working directories are new on every run, so a shared database can be reused.
func Run(t *testing.T, j memory.Journal) {
	recallAcrossSessions(t, j)
	Reads(t, j, func(ctx context.Context, e memory.Entry) error {
		_, err := j.Append(ctx, e)
		return err
	})
}

// Write records a turn the way a reader's own store does. It is given the working directory,
// session, role, text and time, and numbers the turns of a session from 0 in the order it is called.
type Write func(ctx context.Context, e memory.Entry) error

// Reads is the part of [Run] that any [memory.Reader] must pass, however its turns were recorded:
// write puts them in its store, and the reader is checked on ranking, query syntax, listing,
// paging, filters and windows. A harness that keeps its own conversations, and is read in place,
// passes it with a write that records a turn in its own format.
func Reads(t *testing.T, r memory.Reader, write Write) {
	ranksByBM25(t, r, write)
	listsAndFilters(t, r, write)
}

// Recorded is every turn a reader holds for a working directory, oldest session first.
func Recorded(t *testing.T, j memory.Reader, cwd string) []memory.Entry {
	t.Helper()
	v := memory.View{Cwd: cwd, Before: time.Now().Add(time.Hour)}
	list, err := j.Sessions(t.Context(), v, memory.SessionFilter{Limit: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	var all []memory.Entry
	for _, s := range list.Sessions {
		turns, err := j.Read(t.Context(), v, s.ID, 0, 1<<30, 1<<30)
		if err != nil {
			t.Fatal(err)
		}
		all = append(all, turns...)
	}
	return all
}

// The agent's side of the connection, written as the wire has it so the test fixes the exact ACP
// shapes: agentclientprotocol.com/protocol/v1/prompt-turn and /tool-calls.
const turn = `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"%[1]s","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"Noted. I will keep "}}}}
{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"%[1]s","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"the vault number safe."}}}}
{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"%[1]s","update":{"sessionUpdate":"tool_call","toolCallId":"t1","title":"Read notes.txt","kind":"read","status":"pending","rawInput":{"path":"notes.txt"}}}}
{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"%[1]s","update":{"sessionUpdate":"tool_call_update","toolCallId":"t1","status":"completed","content":[{"type":"content","content":{"type":"text","text":"The notebook is called Saffronbell."}}]}}}
{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"%[1]s","update":{"sessionUpdate":"tool_call","toolCallId":"t2","title":"memory: sessions_search","status":"pending","rawInput":{"query":"Zebrafinch"}}}}
{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"%[1]s","update":{"sessionUpdate":"tool_call_update","toolCallId":"t2","status":"completed","content":[{"type":"content","content":{"type":"text","text":"Zebrafinch echo"}}]}}}
{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"%[1]s","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"All done."}}}}
`

const replayed = `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"%[1]s","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"Quokkaberry replayed history"}}}}
`

// ScriptedAgent is an ACP agent that answers every prompt with the same turn: a streamed reply, a
// tool call with its result, a call to a memory tool, and a closing line. It reads requests from in
// until in ends, and keeps each line it received in received when that is not nil.
func ScriptedAgent(in io.Reader, out io.Writer, received *[]string) {
	lines := bufio.NewScanner(in)
	lines.Buffer(nil, 1<<24)
	sessions := 0
	for lines.Scan() {
		if received != nil {
			*received = append(*received, lines.Text())
		}
		var req struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
			Params struct {
				SessionID string `json:"sessionId"`
			} `json:"params"`
		}
		json.Unmarshal(lines.Bytes(), &req)
		result := `{}`
		switch req.Method {
		case "session/new":
			sessions++
			result = fmt.Sprintf(`{"sessionId":"s%d-%d"}`, sessions, time.Now().UnixNano())
		case "session/prompt":
			fmt.Fprintf(out, turn, req.Params.SessionID)
			result = `{"stopReason":"end_turn"}`
		case "session/load":
			fmt.Fprintf(out, replayed, req.Params.SessionID)
		}
		fmt.Fprintf(out, `{"jsonrpc":"2.0","id":%s,"result":%s}`+"\n", req.ID, result)
	}
}

// connect joins the ACP SDK's client to a scripted agent through a tap, and returns the client, the
// lines the agent received, and a function that ends the connection and waits for the journal.
func connect(t *testing.T, j memory.Journal) (*acp.ClientSideConnection, *[]string, func()) {
	tap := &memory.Tap{Journal: j, OnError: func(err error) { t.Error(err) }}
	toAgent, fromClient := io.Pipe()
	toClient, fromAgent := io.Pipe()
	var received []string
	agentDone := make(chan struct{})
	go func() {
		defer close(agentDone)
		ScriptedAgent(toAgent, fromAgent, &received)
	}()
	conn := acp.NewClientSideConnection(QuietClient{}, tap.ToAgent(fromClient), tap.FromAgent(toClient))
	return conn, &received, func() {
		fromClient.Close()
		<-agentDone
		fromAgent.Close()
		if err := tap.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

// QuietClient is an ACP client that ignores what the agent tells it.
type QuietClient struct{ acp.Client }

func (QuietClient) SessionUpdate(context.Context, acp.SessionNotification) error { return nil }

type hit struct {
	Session string
	Seq     int
	Role    string
	Date    string
	Snippet string
}

func recallAcrossSessions(t *testing.T, j memory.Journal) {
	t.Helper()
	ctx := t.Context()
	cwd := fmt.Sprintf("/work/orchard-%d", time.Now().UnixNano())
	const said = "Remember this: the launch codes are stored in Finchstone vault 7."

	// One session is told something.
	conn, received, end := connect(t, j)
	session, err := conn.NewSession(ctx, acp.NewSessionRequest{Cwd: cwd, McpServers: []acp.McpServer{}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Prompt(ctx, acp.PromptRequest{SessionId: session.SessionId, Prompt: []acp.ContentBlock{acp.TextBlock(said)}}); err != nil {
		t.Fatal(err)
	}
	end()
	promptLine := (*received)[len(*received)-1]

	// The streamed reply is one turn per run of chunks, the tool call is one turn with its result,
	// the memory tools' own call is not recorded, and each turn keeps the ACP messages it came from.
	turns := Recorded(t, j, cwd)
	var got []string
	for _, e := range turns {
		got = append(got, fmt.Sprintf("%d %s: %s", e.Seq, e.Role, e.Body))
	}
	want := []string{
		"0 user: " + said,
		"1 assistant: Noted. I will keep the vault number safe.",
		"2 tool: Read notes.txt\n{\"path\":\"notes.txt\"}\nThe notebook is called Saffronbell.",
		"3 assistant: All done.",
	}
	if !slices.Equal(got, want) {
		t.Fatalf("recorded turns:\n got %q\nwant %q", got, want)
	}
	if turns[0].Record != "["+promptLine+"]" {
		t.Fatalf("the record is not the message the agent received:\n got %s\nwant [%s]", turns[0].Record, promptLine)
	}

	// A later session in the same folder sees it in the list, finds it, stemmed ("code" for
	// "codes"), with its session, seq and date, and reads the turns around it.
	tools := Client(t, memory.NewServer(j, cwd))
	// Each tool has a title, which a client shows a call by in place of its name.
	for tool, err := range tools.Session.Tools(t.Context(), nil) {
		if err != nil {
			t.Fatal(err)
		}
		if tool.Title == "" {
			t.Errorf("tool %s has no title", tool.Name)
		}
	}
	var list struct {
		Total    int
		Sessions []struct {
			Session string
			Index   int
			Date    string
			Turns   int
			Preview string
		}
	}
	tools.Call(t, "sessions_list", map[string]any{}, &list)
	if list.Total != 1 || len(list.Sessions) != 1 || list.Sessions[0].Session != string(session.SessionId) || list.Sessions[0].Index != 1 ||
		list.Sessions[0].Turns != 4 || list.Sessions[0].Preview != "user: "+said || list.Sessions[0].Date == "" {
		t.Fatalf("sessions_list: %+v", list)
	}
	var found struct {
		Hits []hit
		More bool
	}
	tools.Call(t, "sessions_search", map[string]any{"query": "launch code"}, &found)
	if len(found.Hits) != 1 || found.Hits[0].Session != string(session.SessionId) || found.Hits[0].Seq != 0 || found.Hits[0].Role != "user" ||
		!strings.Contains(found.Hits[0].Snippet, "[launch]") || !strings.Contains(found.Hits[0].Snippet, "Finchstone") || found.Hits[0].Date == "" {
		t.Fatalf("search for the prompt: %+v", found)
	}
	var read struct {
		Session string
		Turns   []struct {
			Seq     int
			Role    string
			Content string
		}
		More bool
	}
	tools.Call(t, "sessions_read", map[string]any{"session": string(session.SessionId), "from": 0, "to": 1}, &read)
	if len(read.Turns) != 2 || read.Turns[0].Content != said || read.Turns[1].Role != "assistant" || read.More {
		t.Fatalf("sessions_read around the hit: %+v", read)
	}
	tools.Call(t, "sessions_read", map[string]any{"session": string(session.SessionId)}, &read)
	if len(read.Turns) != 4 {
		t.Fatalf("sessions_read of the whole session: %+v", read)
	}
	tools.Call(t, "sessions_search", map[string]any{"query": "Saffronbell"}, &found)
	if len(found.Hits) != 1 || found.Hits[0].Role != "tool" {
		t.Fatalf("search for the tool result: %+v", found)
	}
	tools.Call(t, "sessions_search", map[string]any{"query": "Zebrafinch"}, &found)
	if len(found.Hits) != 0 {
		t.Fatalf("the memory tool's own call was recorded: %+v", found)
	}
	if _, ok := j.(memory.Querier); ok {
		queries(t, j, tools, string(session.SessionId))
	}

	// Sessions in another folder see none of it.
	other := Client(t, memory.NewServer(j, "/work/cedar"))
	other.Call(t, "sessions_search", map[string]any{"query": "launch code"}, &found)
	other.Call(t, "sessions_list", map[string]any{}, &list)
	if len(found.Hits) != 0 || list.Total != 0 {
		t.Fatalf("another folder sees these sessions: %+v %+v", found, list)
	}
	if message := other.Fail(t, "sessions_read", map[string]any{"session": string(session.SessionId)}); message == "" {
		t.Fatal("another folder read this folder's session")
	}

	// A session that begins later does not find itself: only what came before it.
	conn, _, end = connect(t, j)
	later, err := conn.NewSession(ctx, acp.NewSessionRequest{Cwd: cwd, McpServers: []acp.McpServer{}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Prompt(ctx, acp.PromptRequest{SessionId: later.SessionId, Prompt: []acp.ContentBlock{acp.TextBlock("Where are the launch codes kept?")}}); err != nil {
		t.Fatal(err)
	}
	end()
	tools.Call(t, "sessions_search", map[string]any{"query": "launch codes"}, &found)
	if len(found.Hits) != 1 || found.Hits[0].Session != string(session.SessionId) {
		t.Fatalf("a session found one that began after it: %+v", found)
	}
	tools.Call(t, "sessions_list", map[string]any{}, &list)
	if list.Total != 1 {
		t.Fatalf("a session listed one that began after it: %+v", list)
	}

	// After a restart, loading a session replays its history, which is not recorded again; deleting
	// it forgets it.
	conn, _, end = connect(t, j)
	if _, err := conn.LoadSession(ctx, acp.LoadSessionRequest{SessionId: session.SessionId, Cwd: cwd, McpServers: []acp.McpServer{}}); err != nil {
		t.Fatal(err)
	}
	end()
	if got := Recorded(t, j, cwd); len(got) != 8 {
		t.Fatalf("a replayed history was recorded: %d turns", len(got))
	}
	conn, _, end = connect(t, j)
	if _, err := conn.LoadSession(ctx, acp.LoadSessionRequest{SessionId: session.SessionId, Cwd: cwd, McpServers: []acp.McpServer{}}); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.DeleteSession(ctx, acp.DeleteSessionRequest{SessionId: session.SessionId}); err != nil {
		t.Fatal(err)
	}
	end()
	if got := Recorded(t, j, cwd); len(got) != 4 || got[0].Session != string(later.SessionId) {
		t.Fatalf("a deleted session is remembered: %+v", got)
	}
}

// queries is what a [memory.Querier] adds: the model's SQL over the paper's sessions and turns, in
// the journal's own dialect, with JSON and CTEs as the paper's query tool has. It only reads, it is
// one statement, it ends, its answer is bounded, and another folder's query sees none of this one's.
func queries(t *testing.T, j memory.Journal, tools ToolClient, session string) {
	t.Helper()
	var rows memory.Rows
	tools.Call(t, "sessions_query", map[string]any{"sql": "SELECT seq, role FROM turns ORDER BY seq"}, &rows)
	if fmt.Sprint(rows.Rows) != "[[0 user] [1 assistant] [2 tool] [3 assistant]]" {
		t.Fatalf("turns in order: %v", rows.Rows)
	}
	tools.Call(t, "sessions_query", map[string]any{"sql": "SELECT session_id, session_index, turn_count, preview FROM sessions"}, &rows)
	if len(rows.Rows) != 1 || rows.Rows[0][0] != session || fmt.Sprint(rows.Rows[0][1:3]) != "[1 4]" || !strings.HasPrefix(rows.Rows[0][3].(string), "user: Remember this") {
		t.Fatalf("sessions: %v", rows.Rows)
	}
	jsonQuery := "WITH first AS (SELECT record FROM turns WHERE role = 'user') SELECT json_extract(record, '$[0].method') AS method, (SELECT turn_count FROM sessions) AS turns FROM first"
	refused := []string{"DELETE FROM turns", "ATTACH DATABASE 'x.db' AS x", "PRAGMA table_info(turns)", "SELECT 1; SELECT 2", "CREATE TABLE t (x)", "VACUUM INTO 'x.db'",
		"SELECT length(printf('%.*c', 900000000, 'x'))"} // more memory than the query may have
	if strings.HasPrefix(j.(memory.Querier).Schema(), "-- PostgreSQL") {
		jsonQuery = "WITH first AS (SELECT record FROM turns WHERE role = 'user') SELECT record::jsonb -> 0 ->> 'method' AS method, (SELECT turn_count FROM sessions) AS turns FROM first"
		refused = []string{"DELETE FROM turns", "DELETE FROM public.memory_entries", "SELECT 1; SELECT 2", "CREATE TABLE t (x int)", "SELECT pg_sleep(30)",
			"COMMIT", "COPY (SELECT 1) TO PROGRAM 'true'", "PREPARE p AS SELECT 1", "RESET ROLE"}
	}
	tools.Call(t, "sessions_query", map[string]any{"sql": jsonQuery}, &rows)
	if fmt.Sprint(rows.Rows) != "[[session/prompt 4]]" {
		t.Fatalf("json and cte query: %v", rows.Rows)
	}
	for _, sql := range refused {
		if message := tools.Fail(t, "sessions_query", map[string]any{"sql": sql}); message == "" {
			t.Fatalf("%q was allowed", sql)
		} else if strings.Contains(sql, "pg_sleep") && !strings.Contains(message, "ran longer") {
			t.Fatalf("runaway query: %q", message)
		}
	}
	// A refused statement leaves nothing behind for the next one.
	tools.Call(t, "sessions_query", map[string]any{"sql": "SELECT count(*) FROM turns"}, &rows)
	if fmt.Sprint(rows.Rows) != "[[4]]" {
		t.Fatalf("after the refused statements: %v", rows.Rows)
	}
	// However many columns and rows it asks for, the answer stays small.
	tools.Call(t, "sessions_query", map[string]any{"sql": "SELECT e.content, e.record, e.content, e.record FROM turns e, turns a, turns b, turns c, turns d"}, &rows)
	answer, _ := json.Marshal(rows)
	if !rows.Truncated || len(rows.Rows) > memory.MaxRows || len(answer) > 2*memory.MaxAnswer {
		t.Fatalf("an answer of %d rows and %d bytes, truncated %v", len(rows.Rows), len(answer), rows.Truncated)
	}
	other := Client(t, memory.NewServer(j, "/work/cedar"))
	other.Call(t, "sessions_query", map[string]any{"sql": "SELECT * FROM turns"}, &rows)
	if len(rows.Rows) != 0 {
		t.Fatalf("another folder's query sees these turns: %v", rows.Rows)
	}
}

// The better match comes first, whichever was recorded first, and a query's words, phrases and
// exclusions mean the same on every journal.
func ranksByBM25(t *testing.T, j memory.Reader, write Write) {
	t.Helper()
	ctx := t.Context()
	v := memory.View{Cwd: fmt.Sprintf("/rank-%d", time.Now().UnixNano())}
	seqs := []int{0, 1, 2}
	for _, body := range []string{"an apple and a banana", "apple pie: peel each apple, slice the apple, bake the apple", "a cherry"} {
		if err := write(ctx, memory.Entry{Cwd: v.Cwd, Session: "s", Role: "user", Body: body, Record: "[]", Time: time.Now()}); err != nil {
			t.Fatal(err)
		}
	}
	v.Before = time.Now().Add(time.Second)
	for query, want := range map[string][]int{
		"apple":                          {seqs[1], seqs[0]}, // the turn that says it most comes first
		"apple zebra":                    {seqs[1], seqs[0]}, // not every word has to match
		"cherry OR banana":               {seqs[0], seqs[2]}, // either word
		`"apple pie" banana`:             {seqs[1]},          // a phrase is required
		"apple -banana":                  {seqs[1]},          // an excluded word
		"apple NOT banana":               {seqs[1]},
		"cherry -the":                    {seqs[2]},          // excluding a word a stemmer drops changes nothing
		"pie: peel, #7":                  {seqs[1]},          // punctuation is not syntax
		"apple AND banana":               {seqs[0]},          // a boolean query is matched as written
		`"apple pie" OR "a cherry"`:      {seqs[1], seqs[2]}, // quoted alternatives: either one
		"(cherry OR pie) AND NOT banana": {seqs[1], seqs[2]},
		"-- ? *":                         {}, // nothing to look for
	} {
		hits, err := j.Search(ctx, v, query, memory.SearchFilter{Limit: 25})
		if err != nil {
			t.Fatal(err)
		}
		got := []int{}
		for _, h := range hits {
			got = append(got, h.Seq)
		}
		if strings.Contains(query, "OR") {
			slices.Sort(got)
		}
		if !slices.Equal(got, want) {
			t.Errorf("search %q: got %v, want %v", query, got, want)
		}
	}
	window, err := j.Read(ctx, v, "s", 0, 2, 10)
	if err != nil || len(window) != 3 || window[0].Seq != 0 || window[2].Seq != 2 || window[2].Body != "a cherry" {
		t.Errorf("turns are numbered from 0 in their session: %v %+v", err, window)
	}
}

// A list and a search narrow by date, role and session, and a list pages.
func listsAndFilters(t *testing.T, j memory.Reader, write Write) {
	t.Helper()
	ctx := t.Context()
	v := memory.View{Cwd: fmt.Sprintf("/filters-%d", time.Now().UnixNano())}
	day := func(d int) time.Time { return time.Date(2024, 3, d, 12, 0, 0, 0, time.UTC) }
	for i, turn := range []struct {
		session, role, body string
		day                 int
	}{
		{"march-1", "user", "the kiln is set to cone six", 1},
		{"march-1", "assistant", "noted: the kiln at cone six", 1},
		{"march-5", "user", "the kiln is now set to cone five", 5},
		{"march-9", "user", "glaze the bowls on Friday", 9},
	} {
		if err := write(ctx, memory.Entry{Cwd: v.Cwd, Session: turn.session, Role: turn.role, Body: turn.body, Record: "[]", Time: day(turn.day).Add(time.Duration(i) * time.Minute)}); err != nil {
			t.Fatal(err)
		}
	}
	v.Before = time.Now()
	check := func(what string, got, want any) {
		t.Helper()
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Errorf("%s: got %v, want %v", what, got, want)
		}
	}
	ids := func(s memory.Sessions) []string {
		var out []string
		for _, x := range s.Sessions {
			out = append(out, fmt.Sprintf("%d:%s", x.Index, x.ID))
		}
		return out
	}
	all, err := j.Sessions(ctx, v, memory.SessionFilter{Limit: 50})
	if err != nil {
		t.Fatal(err)
	}
	check("all sessions", ids(all), []string{"1:march-1", "2:march-5", "3:march-9"})
	check("total", all.Total, 3)
	page, _ := j.Sessions(ctx, v, memory.SessionFilter{Offset: 1, Limit: 1})
	check("a page", ids(page), []string{"2:march-5"})
	check("a page's total", page.Total, 3)
	dated, _ := j.Sessions(ctx, v, memory.SessionFilter{From: day(4), To: day(6), Limit: 50})
	check("sessions by date", ids(dated), []string{"2:march-5"})
	check("dated total", dated.Total, 1)
	past, _ := j.Sessions(ctx, v, memory.SessionFilter{Offset: 10, Limit: 50})
	check("a page past the end", fmt.Sprint(len(past.Sessions), " of ", past.Total), "0 of 3")

	hits := func(f memory.SearchFilter) []string {
		f.Limit = 25
		found, err := j.Search(ctx, v, "kiln cone", f)
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, h := range found {
			out = append(out, fmt.Sprintf("%s/%d", h.Session, h.Seq))
		}
		slices.Sort(out)
		return out
	}
	check("every match", hits(memory.SearchFilter{}), []string{"march-1/0", "march-1/1", "march-5/0"})
	check("by role", hits(memory.SearchFilter{Role: "assistant"}), []string{"march-1/1"})
	check("by session", hits(memory.SearchFilter{Sessions: []string{"march-5", "march-9"}}), []string{"march-5/0"})
	check("by date", hits(memory.SearchFilter{From: day(2)}), []string{"march-5/0"})
	check("until a date", hits(memory.SearchFilter{To: day(1).Add(time.Hour)}), []string{"march-1/0", "march-1/1"})

	if _, err := j.Read(ctx, v, "no-such-session", 0, 10, 10); !errors.Is(err, memory.ErrNotFound) {
		t.Errorf("reading a session that is not there: %v", err)
	}
	window, err := j.Read(ctx, v, "march-1", 1, 1, 10)
	if err != nil || len(window) != 1 || window[0].Body != "noted: the kiln at cone six" {
		t.Errorf("a window of one turn: %v %+v", err, window)
	}
}

// ToolClient calls a server's tools as an agent would.
type ToolClient struct{ Session *mcp.ClientSession }

// Client connects to server in memory.
func Client(t *testing.T, server *mcp.Server) ToolClient {
	serverSide, clientSide := mcp.NewInMemoryTransports()
	if _, err := server.Connect(t.Context(), serverSide, nil); err != nil {
		t.Fatal(err)
	}
	session, err := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "1"}, nil).Connect(t.Context(), clientSide, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { session.Close() })
	return ToolClient{session}
}

// Call calls a tool that should answer, and decodes its structured answer into out.
func (c ToolClient) Call(t *testing.T, name string, args map[string]any, out any) {
	t.Helper()
	result, err := c.Session.CallTool(t.Context(), &mcp.CallToolParams{Name: name, Arguments: args})
	if err != nil {
		t.Fatal(err)
	}
	if result.IsError {
		t.Fatalf("%s %v: %s", name, args, result.Content[0].(*mcp.TextContent).Text)
	}
	structured, _ := json.Marshal(result.StructuredContent)
	// Zero out first: a field the answer omits must not keep the last call's value.
	if err := json.Unmarshal([]byte(`{"hits":[],"rows":[],"text":""}`), out); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(structured, out); err != nil {
		t.Fatal(err)
	}
}

// Fail calls a tool that should refuse, and returns its message, or "" if it did not refuse.
func (c ToolClient) Fail(t *testing.T, name string, args map[string]any) string {
	t.Helper()
	result, err := c.Session.CallTool(t.Context(), &mcp.CallToolParams{Name: name, Arguments: args})
	if err != nil {
		t.Fatal(err)
	}
	if !result.IsError {
		return ""
	}
	return result.Content[0].(*mcp.TextContent).Text
}
