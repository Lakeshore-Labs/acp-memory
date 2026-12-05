-- The index policy of the paper's reader: Porter stemming over Unicode text
-- (clavia-labs/agent-memory-benchmarks@69d7a690, benchmarks/dolphinbench/log.ts, SEARCH_INDEX_POLICY).
-- An external-content table kept in step by triggers, as sqlite.org/fts5.html section 4.4.3 gives it.
CREATE VIRTUAL TABLE IF NOT EXISTS memory_fts USING fts5 (
    body, content = 'memory_entries', content_rowid = 'id', tokenize = 'porter unicode61'
);
CREATE TRIGGER IF NOT EXISTS memory_entries_ai AFTER INSERT ON memory_entries BEGIN
    INSERT INTO memory_fts (rowid, body) VALUES (new.id, new.body);
END;
CREATE TRIGGER IF NOT EXISTS memory_entries_ad AFTER DELETE ON memory_entries BEGIN
    INSERT INTO memory_fts (memory_fts, rowid, body) VALUES ('delete', old.id, old.body);
END;
