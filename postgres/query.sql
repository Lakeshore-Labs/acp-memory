-- name: AppendEntry :one
INSERT INTO memory_entries (cwd, session, seq, role, body, record, time_ms)
SELECT sqlc.arg(cwd)::text, sqlc.arg(session)::text, coalesce(max(seq) + 1, 0), sqlc.arg(role)::text, sqlc.arg(body)::text, sqlc.arg(record)::text, sqlc.arg(time_ms)::bigint
FROM memory_entries WHERE cwd = sqlc.arg(cwd)::text AND session = sqlc.arg(session)::text
RETURNING id, seq;

-- name: ReadTurns :many
SELECT id, cwd, session, seq, role, body, record, time_ms FROM memory_entries
WHERE cwd = sqlc.arg(cwd) AND session = sqlc.arg(session) AND time_ms < sqlc.arg(before)
  AND seq >= sqlc.arg(from_seq) AND seq <= sqlc.arg(to_seq)
ORDER BY seq LIMIT sqlc.arg(row_limit);

-- name: ForgetSession :exec
DELETE FROM memory_entries WHERE cwd = $1 AND session = $2;
