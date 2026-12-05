package postgres

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"time"

	memory "github.com/Lakeshore-Labs/acp-memory"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Source is a relation of turns for a Reader to read, one row a turn, with these columns:
//
//	id      bigint  -- unique; orders a session's turns, and turns that rank the same
//	session text    -- the session's id, as ACP names it
//	seq     integer -- the turn's place in its session, from 0, without gaps; the reader never
//	                -- filters on it, so a view may compute it
//	role    text    -- 'user', 'assistant' or 'tool'
//	body    text    -- the turn's text, which is searched
//	record  text    -- where the turn came from (Entry.Record), shown to the model's SQL
//	time_ms bigint  -- when it was recorded, Unix milliseconds, never null
//	cwd     text    -- the session's working directory, when the relation knows it (Source.Cwd)
//
// Index is a pg_textsearch BM25 index on exactly the expression body is: on the column, or, for a
// view over another component's own table, on the expression the view gives body. The journal's
// table is one such relation; a harness that keeps its own conversations in Postgres publishes a
// view over them, and nothing is stored twice.
type Source struct {
	Relation string // a table or view, which may be schema-qualified
	Index    string
	// Cwd says the relation has a cwd column, which scopes a view. Otherwise SessionsIn does: the
	// ids of the sessions in a working directory, as the harness lists them (ACP's session/list). A
	// Reader calls it once for each View, which holds only sessions that began before it, so the
	// answer stays complete.
	Cwd        bool
	SessionsIn func(ctx context.Context, cwd string) ([]string, error)
}

// Reader reads a Source as memory's tools read sessions. The search is the same for every source.
type Reader struct {
	pool *pgxpool.Pool
	src  Source

	mu     sync.Mutex
	scopes map[scopeKey]scope
}

type scopeKey struct {
	cwd    string
	before int64
}

type scope struct {
	sessions []string
	at       time.Time
}

var _ memory.Reader = (*Reader)(nil)

// Over reads the turns of src in pool.
func Over(pool *pgxpool.Pool, src Source) *Reader {
	return &Reader{pool: pool, src: src, scopes: map[scopeKey]scope{}}
}

// sessions is the ids of the view's sessions. They are kept a minute: a View is made as its agent
// session opens, and its tools call several times in a turn.
func (r *Reader) sessions(ctx context.Context, v memory.View) ([]string, error) {
	key := scopeKey{v.Cwd, v.Before.UnixMilli()}
	r.mu.Lock()
	s, ok := r.scopes[key]
	r.mu.Unlock()
	if ok && time.Since(s.at) < time.Minute {
		return s.sessions, nil
	}
	ids, err := r.src.SessionsIn(ctx, v.Cwd)
	if err != nil {
		return nil, err
	}
	if ids == nil {
		ids = []string{}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for k, old := range r.scopes {
		if time.Since(old.at) >= time.Minute {
			delete(r.scopes, k)
		}
	}
	r.scopes[key] = scope{sessions: ids, at: time.Now()}
	return ids, nil
}

// scope is the condition that keeps a statement to the view's working directory, on the column
// prefix (as "e." or ""), with its value as the statement's parameter $n.
func (r *Reader) scope(ctx context.Context, v memory.View, prefix string, n int) (string, any, error) {
	if r.src.Cwd {
		return fmt.Sprintf("%scwd = $%d", prefix, n), v.Cwd, nil
	}
	ids, err := r.sessions(ctx, v)
	return fmt.Sprintf("%ssession = ANY($%d)", prefix, n), ids, err
}

// sql names the source's relation and index in a statement written with {turns} and {index}.
func (r *Reader) sql(statement string) string {
	return strings.NewReplacer("{turns}", r.src.Relation, "{index}", "'"+strings.ReplaceAll(r.src.Index, "'", "''")+"'").Replace(statement)
}

func (r *Reader) Sessions(ctx context.Context, v memory.View, f memory.SessionFilter) (memory.Sessions, error) {
	page := memory.Sessions{Sessions: []memory.Session{}}
	where, in, err := r.scope(ctx, v, "", 1)
	if err != nil {
		return page, err
	}
	first, _, _ := r.scope(ctx, v, "e.", 1)
	from, to := bounds(f.From, f.To)
	// The index is a session's place among all the view's sessions, whatever the dates asked for.
	rows, err := r.pool.Query(ctx, r.sql(`WITH s AS (
    SELECT session, min(time_ms) AS first, count(*) AS turns FROM {turns}
    WHERE `+where+` AND time_ms < $2 GROUP BY session
), ranked AS (
    SELECT *, row_number() OVER (ORDER BY first, session) AS idx FROM s
)
SELECT session, idx, first, turns,
       (SELECT role || ': ' || left(body, 400) FROM {turns} e WHERE `+first+` AND e.session = ranked.session ORDER BY id LIMIT 1),
       count(*) OVER ()
FROM ranked WHERE first BETWEEN $3 AND $4 ORDER BY idx LIMIT $5 OFFSET $6`), in, v.Before.UnixMilli(), from, to, f.Limit, f.Offset)
	if err != nil {
		return page, err
	}
	defer rows.Close()
	for rows.Next() {
		var s memory.Session
		var first int64
		var preview *string
		if err := rows.Scan(&s.ID, &s.Index, &first, &s.Turns, &preview, &page.Total); err != nil {
			return page, err
		}
		if preview != nil {
			s.Preview = *preview
		}
		s.Time = time.UnixMilli(first)
		page.Sessions = append(page.Sessions, s)
	}
	if err := rows.Err(); err != nil || len(page.Sessions) > 0 {
		return page, err
	}
	// A page past the end still says how many there are.
	err = r.pool.QueryRow(ctx, r.sql(`SELECT count(*) FROM (SELECT min(time_ms) AS first FROM {turns} WHERE `+where+` AND time_ms < $2 GROUP BY session) s WHERE first BETWEEN $3 AND $4`),
		in, v.Before.UnixMilli(), from, to).Scan(&page.Total)
	return page, err
}

// bounds is a filter's time range in milliseconds, with no bound as the widest.
func bounds(from, to time.Time) (int64, int64) {
	lo, hi := int64(math.MinInt64), int64(math.MaxInt64)
	if !from.IsZero() {
		lo = from.UnixMilli()
	}
	if !to.IsZero() {
		hi = to.UnixMilli()
	}
	return lo, hi
}

// Search: pg_textsearch's BM25 ranks every turn that has any of the words, rarer words and more of
// them first; a lower score is a better one, and zero is no match. The index is named, as its README
// requires of a prepared statement, and the query is always a bound parameter: given as a literal,
// pg_textsearch cannot match the index to a view's body. A required phrase and an excluded word are
// checked with PostgreSQL's websearch_to_tsquery; one made only of words its stemmer drops ("the")
// asks nothing. A snippet is at most 32 words, as the paper's is, with the matched words in
// brackets.
func (r *Reader) Search(ctx context.Context, v memory.View, query string, f memory.SearchFilter) ([]memory.Hit, error) {
	q := memory.ParseQuery(query)
	if len(q.Words)+len(q.Phrases) == 0 {
		return nil, nil
	}
	var required []string
	if q.Boolean {
		required = []string{websearch(query)}
	} else {
		for _, phrase := range q.Phrases {
			required = append(required, `"`+phrase+`"`)
		}
		for _, word := range q.Excluded {
			required = append(required, `-"`+word+`"`)
		}
	}
	where, in, err := r.scope(ctx, v, "", 2)
	if err != nil {
		return nil, err
	}
	var only []string // nil is every session
	if len(f.Sessions) > 0 {
		only = f.Sessions
	}
	from, to := bounds(f.From, f.To)
	rows, err := r.pool.Query(ctx, r.sql(`SELECT session, seq, role, time_ms, body <@> to_bm25query($1, {index}),
       ts_headline('english', body, replace(websearch_to_tsquery('english', $1)::text, '&', '|')::tsquery, 'MaxWords=32, MinWords=16, StartSel=[, StopSel=]')
FROM {turns}
WHERE body <@> to_bm25query($1, {index}) < 0
  AND `+where+` AND time_ms < $3 AND time_ms BETWEEN $4 AND $5 AND ($6 = '' OR role = $6)
  AND ($9::text[] IS NULL OR session = ANY($9))
  AND (numnode(websearch_to_tsquery('english', $7)) = 0 OR to_tsvector('english', body) @@ websearch_to_tsquery('english', $7))
ORDER BY body <@> to_bm25query($1, {index}), id LIMIT $8`),
		strings.Join(append(q.Words, q.Phrases...), " "), in, v.Before.UnixMilli(), from, to, f.Role, strings.Join(required, " "), f.Limit, only)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (memory.Hit, error) {
		var h memory.Hit
		var ms int64
		err := row.Scan(&h.Session, &h.Seq, &h.Role, &ms, &h.Score, &h.Snippet)
		h.Time = time.UnixMilli(ms)
		return h, err
	})
}

// websearch is a boolean query in the syntax of PostgreSQL's websearch_to_tsquery, which is what
// decides the matches: words next to each other must all be there, or joins alternatives, -word
// excludes, and quotes keep a phrase. AND says no more than a space does, NOT is -, and a
// parenthesis is dropped, which websearch_to_tsquery reads as AND before or.
func websearch(query string) string {
	var out []string
	not := false
	for _, token := range strings.Fields(strings.NewReplacer("(", " ", ")", " ").Replace(query)) {
		switch token {
		case "AND":
			continue
		case "OR":
			out = append(out, "or")
		case "NOT":
			not = true
			continue
		default:
			token = strings.TrimRight(token, "*")
			if not {
				token = "-" + token
			}
			out = append(out, token)
		}
		not = false
	}
	return strings.Join(out, " ")
}

func (r *Reader) Read(ctx context.Context, v memory.View, session string, from, to, limit int) ([]memory.Entry, error) {
	where, in, err := r.scope(ctx, v, "", 5)
	if err != nil {
		return nil, err
	}
	// The window is by place, in id order: seq is read for the turns returned, never filtered on.
	count := 0 // to - from + 1, at most limit, without overflow when to is the largest int
	if to >= from {
		count = limit
		if to-from < limit {
			count = to - from + 1
		}
	}
	rows, err := r.pool.Query(ctx, r.sql(`SELECT id, session, seq, role, body, record, time_ms FROM {turns}
WHERE session = $1 AND `+where+` AND time_ms < $2 ORDER BY id OFFSET $3 LIMIT $4`),
		session, v.Before.UnixMilli(), from, count, in)
	if err != nil {
		return nil, err
	}
	turns, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (memory.Entry, error) {
		e := memory.Entry{Cwd: v.Cwd}
		var ms int64
		err := row.Scan(&e.ID, &e.Session, &e.Seq, &e.Role, &e.Body, &e.Record, &ms)
		e.Time = time.UnixMilli(ms)
		return e, err
	})
	if err != nil || len(turns) > 0 {
		return turns, err
	}
	// No turns in the window: a session the view does not hold is not found.
	held, _, _ := r.scope(ctx, v, "", 3)
	var one int
	err = r.pool.QueryRow(ctx, r.sql(`SELECT 1 FROM {turns} WHERE session = $1 AND `+held+` AND time_ms < $2 LIMIT 1`), session, v.Before.UnixMilli(), in).Scan(&one)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, memory.ErrNotFound
	}
	return turns, err
}

// What the model's SQL sees: the paper's tables (lib/sessions.ts), sessions and turns, as views of
// the working directory's turns, with dates as RFC 3339 text in UTC, which sorts and compares as time
// does.
const tables = `
CREATE VIEW turns AS SELECT
    session_id,    -- text: ACP's sessionId
    session_index, -- bigint: the session's place in order, from 1, oldest first
    date,          -- text: when the turn was recorded, RFC 3339, UTC
    seq,           -- integer: the turn's place in its session, from 0
    role,          -- text: 'user', 'assistant' or 'tool'
    content,       -- text: the turn's text
    record         -- text: where the turn came from, often JSON; cast it, record::jsonb, to look inside
FROM ...;
CREATE VIEW sessions AS SELECT
    session_id, session_index,
    date,          -- text: when its first turn was recorded
    turn_count,    -- bigint
    preview        -- text: its first turn, as 'role: text', cut short
FROM ...;`

// Queryable is a reader whose agent also gets sessions_query.
type Queryable struct {
	*Reader
	queries *pgxpool.Pool
}

var _ memory.Querier = (*Queryable)(nil)

// WithQueries lets the model write SQL, run on connections of pool. Whatever pool's role can read,
// the model can read, so give it a role of its own that can read the source and nothing else:
//
//	CREATE ROLE memory_reader LOGIN PASSWORD '...';
//	GRANT SELECT ON memory_entries TO memory_reader;
//
// The views a query sees are the working directory's turns, but that role can also name the source
// and read every directory's. A host that must keep them apart gives the role row-level security,
// or each its own database.
func (r *Reader) WithQueries(pool *pgxpool.Pool) *Queryable {
	return &Queryable{Reader: r, queries: pool}
}

func (r *Queryable) Schema() string { return "-- PostgreSQL\n" + strings.TrimSpace(tables) }

// Query runs the model's SELECT in a transaction that is read-only, limited in time and rolled
// back, on a connection of its own that is closed afterwards: nothing a statement sets, locks or
// prepares outlives it. A statement that returns no columns (COMMIT, COPY, SET) is refused before
// it runs.
func (r *Queryable) Query(ctx context.Context, v memory.View, sql string) (memory.Rows, error) {
	out := memory.Rows{Rows: [][]any{}}
	scope := "cwd = '" + strings.ReplaceAll(v.Cwd, "'", "''") + "'"
	if !r.src.Cwd {
		ids, err := r.sessions(ctx, v)
		if err != nil {
			return out, err
		}
		quoted := make([]string, len(ids))
		for i, id := range ids {
			quoted[i] = "'" + strings.ReplaceAll(id, "'", "''") + "'"
		}
		scope = "session = ANY(ARRAY[" + strings.Join(quoted, ",") + "]::text[])"
	}
	ctx, cancel := context.WithTimeout(ctx, memory.QueryTimeout+2*time.Second) // the server stops it first
	defer cancel()
	acquired, err := r.queries.Acquire(ctx)
	if err != nil {
		return out, err
	}
	conn := acquired.Hijack()
	defer conn.Close(context.WithoutCancel(ctx))
	setup := r.sql(fmt.Sprintf(`BEGIN;
SET LOCAL standard_conforming_strings = on;
SET LOCAL timezone = 'UTC';
CREATE TEMP VIEW turns AS
SELECT e.session AS session_id, s.session_index, to_char(to_timestamp(e.time_ms / 1000.0), 'YYYY-MM-DD"T"HH24:MI:SS"Z"') AS date,
       e.seq, e.role, e.body AS content, e.record
FROM {turns} e JOIN (
    SELECT session, row_number() OVER (ORDER BY min(time_ms), session) AS session_index FROM {turns}
    WHERE %[1]s AND time_ms < %[2]d GROUP BY session
) s ON s.session = e.session
WHERE e.%[1]s AND e.time_ms < %[2]d;
CREATE TEMP VIEW sessions AS
SELECT session_id, session_index, min(date) AS date, count(*) AS turn_count,
       (SELECT f.role || ': ' || left(f.content, 160) FROM turns f WHERE f.session_id = t.session_id ORDER BY f.seq LIMIT 1) AS preview
FROM turns t GROUP BY session_id, session_index;
SET LOCAL search_path = pg_temp, pg_catalog;
SET LOCAL statement_timeout = %[3]d;
SET TRANSACTION READ ONLY`, scope, v.Before.UnixMilli(), memory.QueryTimeout.Milliseconds()))
	if _, err := conn.Exec(ctx, setup); err != nil {
		return out, err
	}
	// Preparing takes one statement, so the model's cannot be followed by another.
	statement, err := conn.Prepare(ctx, "", sql)
	if err != nil {
		return out, queryError(err)
	}
	if len(statement.Fields) == 0 {
		return out, errors.New("write exactly one SELECT statement")
	}
	rows, err := conn.Query(ctx, sql)
	if err != nil {
		return out, queryError(err)
	}
	defer rows.Close()
	for _, f := range statement.Fields {
		out.Columns = append(out.Columns, f.Name)
	}
	for rows.Next() {
		row, err := rows.Values()
		if err != nil {
			return out, err
		}
		if !out.Add(row) {
			break
		}
	}
	rows.Close()
	return out, queryError(rows.Err())
}

func queryError(err error) error {
	var pg *pgconn.PgError
	if errors.As(err, &pg) && pg.Code == "57014" { // query_canceled: the statement timeout
		return fmt.Errorf("the query ran longer than %s", memory.QueryTimeout)
	}
	return err
}
