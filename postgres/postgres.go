// Package postgres keeps the memory journal in PostgreSQL 17 or later, ranked by BM25 with the
// pg_textsearch extension (github.com/timescale/pg_textsearch), which the server must preload.
package postgres

import (
	"context"
	_ "embed"
	"fmt"
	"strings"

	memory "github.com/Lakeshore-Labs/acp-memory"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed schema.sql
var ddl string

// Schema makes the journal's table and indexes in schema, if missing. The database must have
// pg_textsearch (CREATE EXTENSION pg_textsearch), which a superuser makes. A host that makes its
// tables in migrations runs Schema in one; Migrate runs both.
func Schema(schema string) string {
	return strings.ReplaceAll(ddl, "{turns}", qualified(schema, "memory_entries"))
}

// qualified is the relation in schema, quoted; "" is the connection's current schema.
func qualified(schema, relation string) string {
	if schema == "" {
		return relation
	}
	return pgx.Identifier{schema, relation}.Sanitize()
}

// Journal is the turns a Tap records, in a table of its own (memory_entries), read as any Source is.
type Journal struct {
	*Reader
	pool  *pgxpool.Pool
	owned bool
}

var _ memory.Journal = (*Journal)(nil)

// New reads and records the journal in schema, whose tables Schema made, on the host's pool. It
// makes nothing, and every call passes its context on: a host with tenants gives each its own
// database, schema or role, or sets row-level security in the pool's hooks from the principal in ctx.
func New(pool *pgxpool.Pool, schema string) *Journal {
	reader := Over(pool, Source{Relation: qualified(schema, "memory_entries"), Index: qualified(schema, "memory_entries_bm25"), Cwd: true})
	return &Journal{Reader: reader, pool: pool}
}

// Migrate makes pg_textsearch, if the pool's role may, and the journal's tables in schema: for a
// host that has no migrations of its own.
func Migrate(ctx context.Context, pool *pgxpool.Pool, schema string) error {
	if _, err := pool.Exec(ctx, "CREATE EXTENSION IF NOT EXISTS pg_textsearch"); err != nil {
		return fmt.Errorf("the journal needs the pg_textsearch extension, preloaded by the server: %w", err)
	}
	_, err := pool.Exec(ctx, Schema(schema))
	return err
}

// Open is Migrate and New on a pool of its own to the database at url, which Close closes.
func Open(ctx context.Context, url string) (*Journal, error) {
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		return nil, err
	}
	if err := Migrate(ctx, pool, ""); err != nil {
		pool.Close()
		return nil, err
	}
	j := New(pool, "")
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
	err := j.pool.QueryRow(ctx, j.sql(`INSERT INTO {turns} (cwd, session, seq, role, body, record, time_ms)
SELECT $1::text, $2::text, coalesce(max(seq) + 1, 0), $3::text, $4::text, $5::text, $6::bigint
FROM {turns} WHERE cwd = $1::text AND session = $2::text
RETURNING id, seq`), e.Cwd, e.Session, e.Role, body, e.Record, e.Time.UnixMilli()).Scan(&e.ID, &e.Seq)
	return e, err
}

func (j *Journal) Forget(ctx context.Context, cwd, session string) error {
	_, err := j.pool.Exec(ctx, j.sql(`DELETE FROM {turns} WHERE cwd = $1 AND session = $2`), cwd, session)
	return err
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
