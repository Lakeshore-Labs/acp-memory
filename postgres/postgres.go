// Package postgres keeps the memory journal in PostgreSQL 17 or later, ranked by BM25 with the
// pg_textsearch extension (github.com/timescale/pg_textsearch), which the server must preload.
package postgres

import (
	"context"
	_ "embed"
	"fmt"
	"strings"

	memory "github.com/Lakeshore-Labs/acp-memory"
	"github.com/Lakeshore-Labs/acp-memory/postgres/db"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed schema.sql
var table string

// Schema makes the journal's table and indexes, if missing, in the current schema. The database
// must have pg_textsearch (CREATE EXTENSION pg_textsearch), which a superuser makes. A host that
// makes its tables in migrations runs Schema in one; Migrate runs both. The ranking is the same BM25
// as SQLite's FTS5 (pg_textsearch's defaults are k1 = 1.2 and b = 0.75), over PostgreSQL's English
// stemmer, which is Snowball's, a later revision of FTS5's Porter.
var Schema = table + `
CREATE INDEX IF NOT EXISTS memory_entries_bm25 ON memory_entries USING bm25 (body) WITH (text_config = 'english');
`

// Journal is the turns a Tap records, in a table of its own (memory_entries), read as any Source is.
type Journal struct {
	*Reader
	q     *db.Queries
	pool  *pgxpool.Pool
	owned bool
}

var _ memory.Journal = (*Journal)(nil)

// New reads and records the journal in the host's pool, whose tables Schema made. The names are
// unqualified, so the pool's search path names the schema, and every call passes its context on: a
// host with tenants gives each its own database, schema or role, or sets row-level security in the
// pool's hooks from the principal in ctx.
func New(ctx context.Context, pool *pgxpool.Pool) (*Journal, error) {
	reader := Over(pool, Source{Relation: "memory_entries", Index: "memory_entries_bm25", Cwd: true})
	return &Journal{Reader: reader, q: db.New(pool), pool: pool}, nil
}

// Migrate makes pg_textsearch, if the pool's role may, and the journal's tables: for a host that
// has no migrations of its own.
func Migrate(ctx context.Context, pool *pgxpool.Pool) error {
	if _, err := pool.Exec(ctx, "CREATE EXTENSION IF NOT EXISTS pg_textsearch"); err != nil {
		return fmt.Errorf("the journal needs the pg_textsearch extension, preloaded by the server: %w", err)
	}
	_, err := pool.Exec(ctx, Schema)
	return err
}

// Open is Migrate and New on a pool of its own to the database at url, which Close closes.
func Open(ctx context.Context, url string) (*Journal, error) {
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		return nil, err
	}
	if err := Migrate(ctx, pool); err != nil {
		pool.Close()
		return nil, err
	}
	j, _ := New(ctx, pool)
	j.owned = true
	return j, nil
}

func (j *Journal) Close() error {
	if j.owned {
		j.pool.Close()
	}
	return nil
}

func (j *Journal) Append(ctx context.Context, e memory.Entry) (memory.Entry, error) {
	// PostgreSQL's text cannot hold a NUL, which a tool that read a binary file reports: in the
	// searchable text it becomes a space. The record keeps it, as JSON's \u0000.
	body := strings.ReplaceAll(e.Body, "\x00", " ")
	row, err := j.q.AppendEntry(ctx, db.AppendEntryParams{Cwd: e.Cwd, Session: e.Session, Role: e.Role, Body: body, Record: e.Record, TimeMs: e.Time.UnixMilli()})
	e.ID, e.Seq = row.ID, int(row.Seq)
	return e, err
}

func (j *Journal) Forget(ctx context.Context, cwd, session string) error {
	return j.q.ForgetSession(ctx, db.ForgetSessionParams{Cwd: cwd, Session: session})
}

// QueryableJournal is a journal whose agent also gets sessions_query: a Tap records to it, and
// its tools read it, SQL included.
type QueryableJournal struct {
	*Journal
	queries *Queryable
}

var (
	_ memory.Journal = (*QueryableJournal)(nil)
	_ memory.Querier = (*QueryableJournal)(nil)
)

// WithQueries lets the model write SQL, as Reader.WithQueries does, and keeps the journal's Append
// and Forget.
func (j *Journal) WithQueries(pool *pgxpool.Pool) *QueryableJournal {
	return &QueryableJournal{Journal: j, queries: j.Reader.WithQueries(pool)}
}

func (j *QueryableJournal) Query(ctx context.Context, v memory.View, sql string) (memory.Rows, error) {
	return j.queries.Query(ctx, v, sql)
}

func (j *QueryableJournal) Schema() string { return j.queries.Schema() }
