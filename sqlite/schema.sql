-- One row per turn of a session. AUTOINCREMENT keeps an id from being given out twice.
CREATE TABLE IF NOT EXISTS memory_entries (
    id      INTEGER PRIMARY KEY AUTOINCREMENT,
    cwd     TEXT    NOT NULL,
    session TEXT    NOT NULL,
    seq     INTEGER NOT NULL, -- the turn's place in its session, from 0
    role    TEXT    NOT NULL,
    body    TEXT    NOT NULL,
    record  TEXT    NOT NULL,
    time_ms INTEGER NOT NULL,
    UNIQUE (cwd, session, seq)
);
CREATE INDEX IF NOT EXISTS memory_entries_by_time ON memory_entries (cwd, time_ms);
