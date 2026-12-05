-- name: AppendEntry :one
INSERT INTO memory_entries (cwd, session, seq, role, body, record, time_ms)
SELECT sqlc.arg(cwd), sqlc.arg(session), coalesce(max(seq) + 1, 0), sqlc.arg(role), sqlc.arg(body), sqlc.arg(record), sqlc.arg(time_ms)
FROM memory_entries WHERE cwd = sqlc.arg(cwd) AND session = sqlc.arg(session)
RETURNING id, seq;

-- name: ReadTurns :many
SELECT id, cwd, session, seq, role, body, record, time_ms FROM memory_entries
WHERE cwd = sqlc.arg(cwd) AND session = sqlc.arg(session) AND time_ms < sqlc.arg(before)
  AND seq >= sqlc.arg(from_seq) AND seq <= sqlc.arg(to_seq) -- not BETWEEN: sqlc 1.31 drops its parameters on SQLite
ORDER BY seq LIMIT sqlc.arg(limit);

-- name: ForgetSession :exec
DELETE FROM memory_entries WHERE cwd = ? AND session = ?;
