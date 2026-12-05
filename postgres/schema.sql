-- The journal, memory_entries. Its BM25 is SQLite FTS5's (pg_textsearch's defaults are k1 = 1.2 and
-- b = 0.75), over PostgreSQL's English stemmer, Snowball's, a later revision of FTS5's Porter.
CREATE TABLE IF NOT EXISTS {turns} (
    id      BIGINT  GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    cwd     TEXT    NOT NULL,
    session TEXT    NOT NULL,
    seq     INTEGER NOT NULL, -- the turn's place in its session, from 0
    role    TEXT    NOT NULL,
    body    TEXT    NOT NULL,
    record  TEXT    NOT NULL, -- text, not jsonb: jsonb would rewrite the original bytes
    time_ms BIGINT  NOT NULL,
    UNIQUE (cwd, session, seq)
);
CREATE INDEX IF NOT EXISTS memory_entries_by_time ON {turns} (cwd, time_ms);
CREATE INDEX IF NOT EXISTS memory_entries_bm25 ON {turns} USING bm25 (body) WITH (text_config = 'english');
