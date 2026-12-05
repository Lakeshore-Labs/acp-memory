CREATE TABLE IF NOT EXISTS memory_entries (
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
CREATE INDEX IF NOT EXISTS memory_entries_by_time ON memory_entries (cwd, time_ms);
