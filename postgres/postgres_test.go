package postgres_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	memory "github.com/Lakeshore-Labs/acp-memory"
	"github.com/Lakeshore-Labs/acp-memory/memorytest"
	"github.com/Lakeshore-Labs/acp-memory/postgres"
	acp "github.com/coder/acp-go-sdk"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// open is the journal in the PostgreSQL the tests are given, which needs version 17 or later with
// pg_textsearch preloaded (testdata/Dockerfile builds one), and the URL of a role made for the
// model's SQL: it may read the journal's table and nothing else.
func open(t *testing.T) (*postgres.QueryableJournal, string, string) {
	admin := os.Getenv("ACP_MEMORY_PG_URL")
	if admin == "" {
		t.Skip("set ACP_MEMORY_PG_URL to a PostgreSQL with pg_textsearch")
	}
	j, err := postgres.Open(t.Context(), admin)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { j.Close() })
	pool, err := pgxpool.New(t.Context(), admin)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	for _, statement := range []string{
		`DO $$ BEGIN CREATE ROLE acp_memory_reader LOGIN PASSWORD 'reader'; EXCEPTION WHEN duplicate_object THEN NULL; END $$`,
		`GRANT SELECT ON memory_entries TO acp_memory_reader`,
	} {
		if _, err := pool.Exec(t.Context(), statement); err != nil {
			t.Fatal(err)
		}
	}
	reader, _ := url.Parse(admin)
	reader.User = url.UserPassword("acp_memory_reader", "reader")
	queries, err := pgxpool.New(t.Context(), reader.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(queries.Close)
	return j.WithQueries(queries), admin, reader.String()
}

func TestJournal(t *testing.T) {
	j, _, _ := open(t)
	memorytest.Run(t, j)
}

// The model's SQL runs as the role the host made for it: it reads the journal, and neither the
// host's other tables nor the server's files.
func TestTheModelsSQLRunsAsItsOwnRole(t *testing.T) {
	j, _, _ := open(t)
	if _, err := j.Append(t.Context(), memory.Entry{Cwd: "/work/role", Session: "s", Role: "user", Body: "hello", Record: "[]", Time: time.Now()}); err != nil {
		t.Fatal(err)
	}
	tools := memorytest.Client(t, memory.NewServer(j, "/work/role"))
	var rows memory.Rows
	tools.Call(t, "sessions_query", map[string]any{"sql": "SELECT current_user, count(*) FROM turns"}, &rows)
	if len(rows.Rows) != 1 || rows.Rows[0][0] != "acp_memory_reader" {
		t.Fatalf("the query ran as %v", rows.Rows)
	}
	for _, sql := range []string{"SELECT rolpassword FROM pg_authid", "SELECT pg_read_file('/etc/passwd')", "SELECT * FROM pg_ls_dir('/')"} {
		if message := tools.Fail(t, "sessions_query", map[string]any{"sql": sql}); !strings.Contains(message, "permission denied") {
			t.Errorf("%s: %q", sql, message)
		}
	}
}

// What a tool read from a binary file is recorded, searched and queried, NUL and all.
func TestAnEntryWithANUL(t *testing.T) {
	j, _, _ := open(t)
	cwd := "/work/nul-" + time.Now().Format("150405.000000")
	if _, err := j.Append(t.Context(), memory.Entry{Cwd: cwd, Session: "s", Role: "tool", Body: "header\x00Quillfeather", Record: `["a\u0000b"]`, Time: time.Now()}); err != nil {
		t.Fatal(err)
	}
	v := memory.View{Cwd: cwd, Before: time.Now().Add(time.Second)}
	if hits, err := j.Search(t.Context(), v, "Quillfeather", memory.SearchFilter{Limit: 25}); err != nil || len(hits) != 1 {
		t.Fatalf("search: %v %+v", err, hits)
	}
	if rows, err := j.Query(t.Context(), v, "SELECT record FROM turns"); err != nil || len(rows.Rows) != 1 {
		t.Fatalf("query: %v %+v", err, rows)
	}
}

// Without a pool for the model's SQL, the agent has search and read, and no SQL tools.
func TestWithoutQueriesTheAgentHasNoSQLTools(t *testing.T) {
	j, _, _ := open(t)
	tools := memorytest.Client(t, memory.NewServer(j.Journal, "/work/none"))
	listed, err := tools.Session.ListTools(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, tool := range listed.Tools {
		names = append(names, tool.Name)
	}
	if got := strings.Join(names, " "); got != "sessions_list sessions_read sessions_search" {
		t.Fatalf("tools: %s", got)
	}
}

func TestALiveAgentRecallsWhatAnotherWasTold(t *testing.T) {
	j, admin, reader := open(t)
	command := filepath.Join(t.TempDir(), "acp-memory-postgres")
	if out, err := exec.Command("go", "build", "-o", command, "./cmd/acp-memory-postgres").CombinedOutput(); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	memorytest.Live(t, j, func(cwd string) acp.McpServer {
		return acp.McpServer{Stdio: &acp.McpServerStdio{Name: "memory", Command: command, Args: []string{"-cwd", cwd},
			Env: []acp.EnvVariable{{Name: "ACP_MEMORY_POSTGRES", Value: admin}, {Name: "ACP_MEMORY_POSTGRES_QUERIES", Value: reader}}}}
	})
}

func TestRecall(t *testing.T) {
	file := os.Getenv("ACP_MEMORY_RECALL")
	if file == "" {
		t.Skip("set ACP_MEMORY_RECALL to a corpus file")
	}
	j, _, _ := open(t)
	memorytest.Recall(t, j, file)
}

// A component that keeps its own turns, as JSON in a table of its own, publishes a view over them
// and a BM25 index on the view's text: Over reads it as it reads the journal, with nothing copied,
// and the search uses the index.
func TestOverAViewOfAnotherComponentsTable(t *testing.T) {
	_, admin, _ := open(t)
	pool, err := pgxpool.New(t.Context(), admin)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	schema := fmt.Sprintf("over_%d", time.Now().UnixNano())
	exec := func(statements ...string) {
		t.Helper()
		for _, s := range statements {
			if _, err := pool.Exec(t.Context(), strings.ReplaceAll(s, "{s}", schema)); err != nil {
				t.Fatalf("%s: %v", s, err)
			}
		}
	}
	exec(`CREATE SCHEMA {s}`,
		// The component's own storage: one JSON record a row, in its own format.
		`CREATE TABLE {s}.records (id bigserial PRIMARY KEY, conversation text NOT NULL, record text NOT NULL)`,
		`CREATE TABLE {s}.conversations (conversation text PRIMARY KEY, cwd text NOT NULL)`,
		// What it publishes: the text of a record, never failing on a record it cannot read, a view
		// of turns, and the index on the same expression.
		// The index runs the function on every write, so it must never fail: a record that is not
		// JSON, or holds a NUL PostgreSQL's jsonb refuses, has no text.
		`CREATE FUNCTION {s}.doc(record text) RETURNS jsonb LANGUAGE sql IMMUTABLE AS $$
			SELECT CASE WHEN replace(record, '\u0000', '') IS JSON OBJECT THEN replace(record, '\u0000', '')::jsonb END $$`,
		`CREATE FUNCTION {s}.turn_text(record text) RETURNS text LANGUAGE sql IMMUTABLE AS $$
			SELECT coalesce({s}.doc(record) ->> 'text', '') $$`,
		`CREATE VIEW {s}.turns AS SELECT id, conversation AS session,
			(SELECT count(*) FROM {s}.records p WHERE p.conversation = r.conversation AND p.id < r.id AND {s}.doc(p.record) ? 'role')::integer AS seq,
			{s}.doc(record) ->> 'role' AS role, {s}.turn_text(record) AS body, record, coalesce(({s}.doc(record) ->> 'at')::bigint, 0) AS time_ms
			FROM {s}.records r WHERE {s}.doc(record) ? 'role'`,
		`CREATE INDEX turns_bm25 ON {s}.records USING bm25 (({s}.turn_text(record))) WITH (text_config = 'english')`)
	defer pool.Exec(context.WithoutCancel(t.Context()), "DROP SCHEMA "+schema+" CASCADE")

	reader := postgres.Over(pool, postgres.Source{Relation: schema + ".turns", Index: schema + ".turns_bm25",
		SessionsIn: func(ctx context.Context, cwd string) ([]string, error) {
			rows, err := pool.Query(ctx, "SELECT conversation FROM "+schema+".conversations WHERE cwd = $1", cwd)
			if err != nil {
				return nil, err
			}
			return pgx.CollectRows(rows, pgx.RowTo[string])
		}})
	memorytest.Reads(t, reader, func(ctx context.Context, e memory.Entry) error {
		record, _ := json.Marshal(map[string]any{"role": e.Role, "text": e.Body, "at": e.Time.UnixMilli()})
		if _, err := pool.Exec(ctx, "INSERT INTO "+schema+".conversations VALUES ($1, $2) ON CONFLICT DO NOTHING", e.Session, e.Cwd); err != nil {
			return err
		}
		_, err := pool.Exec(ctx, "INSERT INTO "+schema+".records (conversation, record) VALUES ($1, $2)", e.Session, string(record))
		return err
	})

	// A record the component cannot read is still stored: the index never fails its writes.
	exec(`INSERT INTO {s}.records (conversation, record) VALUES ('s', 'not json'), ('s', '{"text": "a\u0000b"}')`)

	// With enough rows that a scan would cost more, the search uses the index.
	exec(`INSERT INTO {s}.records (conversation, record)
		SELECT 'bulk-' || (i % 50), json_build_object('role', 'user', 'text', 'filler words number ' || i, 'at', 1)::text FROM generate_series(1, 20000) i`,
		`ANALYZE {s}.records`)
	var plan strings.Builder
	rows, err := pool.Query(t.Context(), "EXPLAIN SELECT id FROM "+schema+".turns WHERE body <@> to_bm25query($1, '"+schema+".turns_bm25') < 0 AND session = ANY($2) ORDER BY body <@> to_bm25query($1, '"+schema+".turns_bm25'), id LIMIT 25", "kiln cone", []string{"march-1"})
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var line string
		rows.Scan(&line)
		plan.WriteString(line + "\n")
	}
	if !strings.Contains(plan.String(), "turns_bm25") {
		t.Errorf("the search does not use the index:\n%s", plan.String())
	}
}

// A host's migrations make the journal's tables in a schema of its own, and it runs with a role that
// may not create anything and whose search path does not name that schema: New makes nothing, and
// that role records and searches.
func TestNewNeedsNoRightToCreate(t *testing.T) {
	_, admin, _ := open(t)
	pool, err := pgxpool.New(t.Context(), admin)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	for _, statement := range []string{
		`DO $$ BEGIN CREATE ROLE acp_memory_service LOGIN PASSWORD 'service'; EXCEPTION WHEN duplicate_object THEN NULL; END $$`,
		`REVOKE CREATE ON SCHEMA public FROM acp_memory_service`,
		`CREATE SCHEMA IF NOT EXISTS "host's"`,
		postgres.Schema("host's"),
		`GRANT USAGE ON SCHEMA "host's" TO acp_memory_service`,
		`GRANT SELECT, INSERT, DELETE ON "host's".memory_entries TO acp_memory_service`,
	} {
		if _, err := pool.Exec(t.Context(), statement); err != nil {
			t.Fatal(err)
		}
	}
	service, _ := url.Parse(admin)
	service.User = url.UserPassword("acp_memory_service", "service")
	runtime, err := pgxpool.New(t.Context(), service.String())
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.Close()
	j := postgres.New(runtime, "host's")
	cwd := fmt.Sprintf("/work/service-%d", time.Now().UnixNano())
	if _, err := j.Append(t.Context(), memory.Entry{Cwd: cwd, Session: "s", Role: "user", Body: "the kiln is set to cone six", Record: "[]", Time: time.Now()}); err != nil {
		t.Fatal(err)
	}
	hits, err := j.Search(t.Context(), memory.View{Cwd: cwd, Before: time.Now().Add(time.Second)}, "kiln", memory.SearchFilter{Limit: 25})
	if err != nil || len(hits) != 1 {
		t.Fatalf("the service role's search found %+v (%v)", hits, err)
	}
	if err := j.Forget(t.Context(), cwd, "s"); err != nil {
		t.Fatal(err)
	}
	if hits, err := j.Search(t.Context(), memory.View{Cwd: cwd, Before: time.Now().Add(time.Second)}, "kiln", memory.SearchFilter{Limit: 25}); err != nil || len(hits) != 0 {
		t.Fatalf("after Forget, the search found %+v (%v)", hits, err)
	}
}
