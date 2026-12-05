package sqlite

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	memory "github.com/Lakeshore-Labs/acp-memory"
	"github.com/ncruces/go-sqlite3"
)

// The model's SQL runs on a private in-memory copy of the view's turns, on a connection that can
// only read: it cannot change the journal, attach another file, or see another working directory.
// The tables are the paper's (lib/sessions.ts): sessions and turns, with dates as RFC 3339 text in
// UTC, which sorts and compares as time does.
//
// The whole view is copied for each call. Keep a copy per session, refreshed by the newest id, once
// a working directory is too large to load in a few milliseconds.
const tables = `
CREATE TABLE turns (
    session_id    TEXT    NOT NULL, -- ACP's sessionId
    session_index INTEGER NOT NULL, -- the session's place in order, from 1, oldest first
    date          TEXT    NOT NULL, -- when the turn was recorded: RFC 3339, UTC
    seq           INTEGER NOT NULL, -- the turn's place in its session, from 0
    role          TEXT    NOT NULL, -- 'user', 'assistant' or 'tool'
    content       TEXT    NOT NULL, -- the turn's text
    record        TEXT    NOT NULL, -- a JSON array of the original ACP messages
    PRIMARY KEY (session_id, seq)
);
CREATE TABLE sessions (
    session_id    TEXT    PRIMARY KEY,
    session_index INTEGER NOT NULL,
    date          TEXT    NOT NULL, -- when its first turn was recorded
    turn_count    INTEGER NOT NULL,
    preview       TEXT    NOT NULL  -- its first turn, as 'role: text', cut short
);`

func (j *Journal) Schema() string { return "-- SQLite\n" + strings.TrimSpace(tables) }

func (j *Journal) snapshot(ctx context.Context, v memory.View) (*sqlite3.Conn, error) {
	rows, err := j.db.QueryContext(ctx, `WITH s AS (
    SELECT session, row_number() OVER (ORDER BY min(time_ms), session) AS idx FROM memory_entries
    WHERE cwd = ?1 AND time_ms < ?2 GROUP BY session
)
SELECT e.session, s.idx, e.time_ms, e.seq, e.role, e.body, e.record
FROM memory_entries e JOIN s ON s.session = e.session
WHERE e.cwd = ?1 AND e.time_ms < ?2 ORDER BY s.idx, e.seq`, v.Cwd, v.Before.UnixMilli())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	c, err := sqlite3.Open(":memory:")
	if err != nil {
		return nil, err
	}
	fail := func(err error) (*sqlite3.Conn, error) { return nil, errors.Join(err, c.Close()) }
	if err := c.Exec(tables + "; BEGIN"); err != nil {
		return fail(err)
	}
	insert, _, err := c.Prepare("INSERT INTO turns VALUES (?, ?, ?, ?, ?, ?, ?)")
	if err != nil {
		return fail(err)
	}
	defer insert.Close()
	for rows.Next() {
		var session, role, body, record string
		var index, ms, seq int64
		if err := rows.Scan(&session, &index, &ms, &seq, &role, &body, &record); err != nil {
			return fail(err)
		}
		insert.BindText(1, session)
		insert.BindInt64(2, index)
		insert.BindText(3, time.UnixMilli(ms).UTC().Format(time.RFC3339))
		insert.BindInt64(4, seq)
		insert.BindText(5, role)
		insert.BindText(6, body)
		insert.BindText(7, record)
		if err := insert.Exec(); err != nil {
			return fail(err)
		}
		insert.Reset()
	}
	if err := rows.Err(); err != nil {
		return fail(err)
	}
	if err := c.Exec(`INSERT INTO sessions
SELECT session_id, session_index, min(date), count(*),
       (SELECT f.role || ': ' || substr(f.content, 1, 160) FROM turns f WHERE f.session_id = t.session_id ORDER BY f.seq LIMIT 1)
FROM turns t GROUP BY session_id; COMMIT`); err != nil {
		return fail(err)
	}
	// From here the connection only reads: no ATTACH, no PRAGMA, no writes, not even to this copy.
	err = c.SetAuthorizer(func(action sqlite3.AuthorizerActionCode, _, _, _, _ string) sqlite3.AuthorizerReturnCode {
		switch action {
		case sqlite3.AUTH_SELECT, sqlite3.AUTH_READ, sqlite3.AUTH_FUNCTION, sqlite3.AUTH_RECURSIVE:
			return sqlite3.AUTH_OK
		}
		return sqlite3.AUTH_DENY
	})
	if err != nil {
		return fail(err)
	}
	return c, nil
}

// maxValue is the longest string or blob a query may build. The entries themselves are loaded
// before the limit is set, so a long entry is still there to be read.
const maxValue = 16 << 20

// Query runs one SELECT over the view's sessions and turns.
func (j *Journal) Query(ctx context.Context, v memory.View, sql string) (out memory.Rows, err error) {
	out.Rows = [][]any{}
	c, err := j.snapshot(ctx, v)
	if err != nil {
		return out, err
	}
	defer c.Close()
	// SQLite here runs in a WebAssembly memory of fixed size, and running out of it is a panic in
	// the driver: the limit keeps a query well short of that, and a panic is the query's error.
	c.Limit(sqlite3.LIMIT_LENGTH, maxValue)
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("the query could not run: %v", r)
		}
	}()
	ctx, cancel := context.WithTimeout(ctx, memory.QueryTimeout)
	defer cancel()
	c.SetInterrupt(ctx)

	stmt, tail, err := c.Prepare(sql)
	if err != nil {
		return out, err
	}
	if stmt == nil || strings.TrimSpace(tail) != "" {
		if stmt != nil {
			stmt.Close()
		}
		return out, errors.New("write exactly one SELECT statement")
	}
	defer stmt.Close()
	for i := range stmt.ColumnCount() {
		out.Columns = append(out.Columns, stmt.ColumnName(i))
	}
	for stmt.Step() {
		row := make([]any, len(out.Columns))
		for i := range row {
			switch stmt.ColumnType(i) {
			case sqlite3.INTEGER:
				row[i] = stmt.ColumnInt64(i)
			case sqlite3.FLOAT:
				row[i] = stmt.ColumnFloat(i)
			case sqlite3.NULL:
			case sqlite3.BLOB:
				row[i] = stmt.ColumnRawBlob(i)
			default:
				row[i] = stmt.ColumnText(i)
			}
		}
		if !out.Add(row) {
			break
		}
	}
	if err := stmt.Err(); err != nil {
		if ctx.Err() != nil {
			return out, fmt.Errorf("the query ran longer than %s", memory.QueryTimeout)
		}
		return out, err
	}
	return out, nil
}
