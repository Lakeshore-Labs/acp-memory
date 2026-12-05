// Package sqlite keeps the memory journal in one SQLite file, searched with FTS5 and ranked by BM25:
// the store the paper's reader was scored on.
package sqlite

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"math"
	"net/url"
	"strings"
	"time"

	memory "github.com/Lakeshore-Labs/acp-memory"
	"github.com/Lakeshore-Labs/acp-memory/sqlite/db"
	"github.com/ncruces/go-sqlite3"
	"github.com/ncruces/go-sqlite3/driver"
	"github.com/ncruces/go-sqlite3/ext/fts5"
)

//go:embed schema.sql
var schema string

//go:embed fts.sql
var fts string

type Journal struct {
	db    *sql.DB
	q     *db.Queries
	owned bool
}

var (
	_ memory.Journal = (*Journal)(nil)
	_ memory.Querier = (*Journal)(nil)
)

// New keeps the journal in the host's database, creating its tables if need be. The database must be
// opened with this module's driver and FTS5 on every connection:
// driver.Open(dsn, fts5.Register) from github.com/ncruces/go-sqlite3. A host with tenants gives each
// its own file.
func New(d *sql.DB) (*Journal, error) {
	if err := install(d, schema+fts); err != nil {
		return nil, err
	}
	return &Journal{db: d, q: db.New(d)}, nil
}

// Open is New on the file at path, created if need be, which Close closes. Several processes may
// open the same file, at the same moment too: it is in WAL mode, and each waits up to five seconds
// for another.
func Open(path string) (*Journal, error) {
	d, err := driver.Open("file:"+(&url.URL{Path: path}).EscapedPath()+"?_pragma=busy_timeout(5000)", fts5.Register)
	if err != nil {
		return nil, err
	}
	// WAL is a property of the file, set once; the schema follows in the same wait.
	if err := install(d, "PRAGMA journal_mode = wal;"+schema+fts); err != nil {
		return nil, errors.Join(err, d.Close())
	}
	return &Journal{db: d, q: db.New(d), owned: true}, nil
}

// install runs the journal's setup, again while another connection holds the file: SQLite's busy
// timeout does not cover a change of journal mode or the first write to a new file.
func install(d *sql.DB, script string) error {
	deadline := time.Now().Add(5 * time.Second)
	for {
		_, err := d.Exec(script)
		if err == nil || !errors.Is(err, sqlite3.BUSY) || time.Now().After(deadline) {
			return err
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func (j *Journal) Close() error {
	if j.owned {
		return j.db.Close()
	}
	return nil
}

func (j *Journal) Append(ctx context.Context, e memory.Entry) (memory.Entry, error) {
	row, err := j.q.AppendEntry(ctx, db.AppendEntryParams{Cwd: e.Cwd, Session: e.Session, Role: e.Role, Body: e.Body, Record: e.Record, TimeMs: e.Time.UnixMilli()})
	e.ID, e.Seq = row.ID, int(row.Seq)
	return e, err
}

func (j *Journal) Sessions(ctx context.Context, v memory.View, f memory.SessionFilter) (memory.Sessions, error) {
	page := memory.Sessions{Sessions: []memory.Session{}}
	from, to := bounds(f.From, f.To)
	// The index is a session's place among all the view's sessions, whatever the dates asked for.
	const sessions = `WITH s AS (
    SELECT session, min(time_ms) AS first, count(*) AS turns FROM memory_entries
    WHERE cwd = ?1 AND time_ms < ?2 GROUP BY session
), ranked AS (
    SELECT *, row_number() OVER (ORDER BY first, session) AS idx FROM s
)
SELECT session, idx, first, turns,
       (SELECT role || ': ' || substr(body, 1, 400) FROM memory_entries e WHERE e.cwd = ?1 AND e.session = ranked.session ORDER BY seq LIMIT 1)
FROM ranked WHERE first BETWEEN ?3 AND ?4 ORDER BY idx LIMIT ?5 OFFSET ?6`
	if err := j.db.QueryRowContext(ctx, `SELECT count(*) FROM (SELECT min(time_ms) AS first FROM memory_entries WHERE cwd = ? AND time_ms < ? GROUP BY session) WHERE first BETWEEN ? AND ?`,
		v.Cwd, v.Before.UnixMilli(), from, to).Scan(&page.Total); err != nil {
		return page, err
	}
	rows, err := j.db.QueryContext(ctx, sessions, v.Cwd, v.Before.UnixMilli(), from, to, f.Limit, f.Offset)
	if err != nil {
		return page, err
	}
	defer rows.Close()
	for rows.Next() {
		var s memory.Session
		var first int64
		if err := rows.Scan(&s.ID, &s.Index, &first, &s.Turns, &s.Preview); err != nil {
			return page, err
		}
		s.Time = time.UnixMilli(first)
		page.Sessions = append(page.Sessions, s)
	}
	return page, rows.Err()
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

// expression is the FTS5 expression a query is searched with: any of its words or phrases, every
// phrase, and none of what it excludes. It is "" for a query with nothing to look for.
func expression(query string) string {
	q := memory.ParseQuery(query)
	quote := func(terms []string) []string {
		out := make([]string, len(terms))
		for i, term := range terms {
			out[i] = `"` + strings.ReplaceAll(term, `"`, `""`) + `"`
		}
		return out
	}
	phrases := quote(q.Phrases)
	wanted := append(quote(q.Words), phrases...)
	if len(wanted) == 0 {
		return ""
	}
	expression := "(" + strings.Join(wanted, " OR ") + ")"
	if len(phrases) > 0 {
		expression = strings.Join(phrases, " AND ") + " AND " + expression
	}
	if len(q.Excluded) > 0 {
		expression = "(" + expression + ") NOT (" + strings.Join(quote(q.Excluded), " OR ") + ")"
	}
	return expression
}

// Search ranks with the paper's index: Porter stemming, BM25 with the journal's order breaking
// ties, and a 32-token snippet with the matched words in brackets. CROSS JOIN keeps the full-text
// index first: given the choice, SQLite starts from the working directory's turns and tests the
// match on each, which is a thousand times slower.
func (j *Journal) Search(ctx context.Context, v memory.View, query string, f memory.SearchFilter) ([]memory.Hit, error) {
	if memory.ParseQuery(query).Boolean {
		// The model's own FTS5 query, unchanged. One that FTS5 cannot read (router.go, #4208) is
		// searched as plain words instead.
		if hits, err := j.match(ctx, v, query, f); err == nil || ctx.Err() != nil {
			return hits, err
		}
	}
	return j.match(ctx, v, expression(query), f)
}

func (j *Journal) match(ctx context.Context, v memory.View, match string, f memory.SearchFilter) ([]memory.Hit, error) {
	if match == "" {
		return nil, nil
	}
	from, to := bounds(f.From, f.To)
	where := []string{"memory_fts MATCH ?", "e.cwd = ?", "e.time_ms < ?", "e.time_ms BETWEEN ? AND ?"}
	args := []any{match, v.Cwd, v.Before.UnixMilli(), from, to}
	if f.Role != "" {
		where, args = append(where, "e.role = ?"), append(args, f.Role)
	}
	if len(f.Sessions) > 0 {
		where = append(where, "e.session IN ("+strings.TrimSuffix(strings.Repeat("?,", len(f.Sessions)), ",")+")")
		for _, s := range f.Sessions {
			args = append(args, s)
		}
	}
	rows, err := j.db.QueryContext(ctx, searchSQL(where), append(args, f.Limit)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var hits []memory.Hit
	for rows.Next() {
		var h memory.Hit
		var ms int64
		if err := rows.Scan(&h.Session, &h.Seq, &h.Role, &ms, &h.Score, &h.Snippet); err != nil {
			return nil, err
		}
		h.Time = time.UnixMilli(ms)
		hits = append(hits, h)
	}
	return hits, rows.Err()
}

// searchSQL is the search statement with its conditions.
func searchSQL(where []string) string {
	return `SELECT e.session, e.seq, e.role, e.time_ms, bm25(memory_fts), snippet(memory_fts, 0, '[', ']', '…', 32)
FROM memory_fts CROSS JOIN memory_entries e ON e.id = memory_fts.rowid
WHERE ` + strings.Join(where, " AND ") + `
ORDER BY bm25(memory_fts), e.id LIMIT ?`
}

func (j *Journal) Read(ctx context.Context, v memory.View, session string, from, to, limit int) ([]memory.Entry, error) {
	rows, err := j.q.ReadTurns(ctx, db.ReadTurnsParams{Cwd: v.Cwd, Session: session, Before: v.Before.UnixMilli(), FromSeq: int64(from), ToSeq: int64(to), Limit: int64(limit)})
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		var one int
		err := j.db.QueryRowContext(ctx, `SELECT 1 FROM memory_entries WHERE cwd = ? AND session = ? AND time_ms < ? LIMIT 1`, v.Cwd, session, v.Before.UnixMilli()).Scan(&one)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, memory.ErrNotFound
		}
		return nil, err
	}
	turns := make([]memory.Entry, len(rows))
	for i, r := range rows {
		turns[i] = memory.Entry{ID: r.ID, Cwd: r.Cwd, Session: r.Session, Seq: int(r.Seq), Role: r.Role, Body: r.Body, Record: r.Record, Time: time.UnixMilli(r.TimeMs)}
	}
	return turns, nil
}

func (j *Journal) Forget(ctx context.Context, cwd, session string) error {
	return j.q.ForgetSession(ctx, db.ForgetSessionParams{Cwd: cwd, Session: session})
}
