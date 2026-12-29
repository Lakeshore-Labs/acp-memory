# acp-memory

Memory across sessions for agents that speak ACP. It records what a session shows over ACP, and a
later session, in any harness, can search that record and reopen the original message.

The idea is from Hatchery's "The Bitter Lesson for Agent Memory": keep the raw log, index it with
full-text search, and let the model do the searching. No model extracts or summarizes anything, and
there are no embeddings.

## Layout

| Module | What it holds | Depends on |
| --- | --- | --- |
| `acp-memory` | The `Journal` port, the ACP recorder (`Tap`), the MCP tools, and `memorytest` | the MCP Go SDK (and the ACP Go SDK, for `memorytest` alone) |
| `acp-memory/sqlite` | A `Journal` on SQLite FTS5, and the `acp-memory-sqlite` command | the core, a SQLite driver |
| `acp-memory/postgres` | A `Journal` on PostgreSQL `pg_textsearch`, and the `acp-memory-postgres` command | the core, pgx |

The core has no database code. A host imports the adapter it uses, or writes its own `Journal` and
proves it with `memorytest.Run(t, journal)`.

## Embed it

```go
journal, _ := sqlite.Open("journal.sqlite") // or sqlite.New(db), postgres.Open(ctx, url)
tap := &memory.Tap{Journal: journal}
defer tap.Close()

// The agent's two streams, wrapped before the ACP SDK gets them. Nothing on the wire changes.
conn := acp.NewClientSideConnection(client, tap.ToAgent(agentStdin), tap.FromAgent(agentStdout))

// Give the session the tools through ACP's own mcpServers, as a command the agent runs...
conn.NewSession(ctx, acp.NewSessionRequest{Cwd: cwd, McpServers: []acp.McpServer{{Stdio: &acp.McpServerStdio{
    Name: "memory", Command: "acp-memory-sqlite", Args: []string{"-db", "journal.sqlite", "-cwd", cwd},
}}}})

// ...or as a URL, for an agent whose capabilities include mcpCapabilities.http.
http.Handle("/memory", memory.Handler(journal, cwdOfRequest))
```

Sessions in the same working directory share memory. That directory, ACP's `cwd`, is the only
grouping the library knows.

harness-ui's [`examples/memory`](https://github.com/Lakeshore-Labs/harness-ui/tree/main/examples/memory)
is a complete host built this way, serving the tools to the agent over ACP from its own process.

## Use it without Go

Each adapter's command does both jobs for a client in any language. Started in place of the agent,
it runs the agent and records the conversation. Named in `mcpServers`, it serves the tools.

```sh
go install github.com/Lakeshore-Labs/acp-memory/sqlite/cmd/acp-memory-sqlite@latest

# the agent's command becomes:
acp-memory-sqlite -db journal.sqlite -- npx -y @agentclientprotocol/claude-agent-acp
# and the session's mcpServers gains:
acp-memory-sqlite -db journal.sqlite -cwd /the/session/cwd
```

`acp-memory-postgres` is the same, with the connection string in `ACP_MEMORY_POSTGRES`, and the
connection string of the role for the model's SQL in `ACP_MEMORY_POSTGRES_QUERIES`.

## What the agent gets

The four tools of the paper's multi-session library (`lib/sessions.ts` in
[clavia-labs/agent-memory-benchmarks](https://github.com/clavia-labs/agent-memory-benchmarks/blob/69d7a69018ba955dbdb06103ea4edf31445393f8/lib/sessions.ts)),
with its names and limits:

| Tool | What it does | Example |
| --- | --- | --- |
| `sessions_list` | The earlier sessions, oldest first: id, place, date, turns, first turn | `{"from": "2024-03-01"}` |
| `sessions_search` | Ranked search of every turn; each hit has its session, seq, date and a snippet with matches in `[brackets]`. Narrow by date, role or session | `{"query": "kiln cone", "role": "user"}` |
| `sessions_read` | The turns of one session from seq to seq: a window around a hit | `{"session": "s1", "from": 4, "to": 8}` |
| `sessions_query` | One read-only `SELECT` over `sessions` and `turns`, in the journal's own SQL | `{"sql": "SELECT session_id, date FROM sessions ORDER BY date DESC LIMIT 3"}` |

Each agent session sees the sessions recorded in its working directory before it began, not
itself: the question it was just asked is not a hit. The instructions the server gives follow the
paper's runner: search before acting, read the turns rather than rely on a snippet, and go by what
a later session says.

Where this differs from the paper, on purpose:

- **Plain words are ranked by any of them.** The paper passes the model's query to FTS5, where
  every word must match; a query like `calendar brunch January 8 Central` then often finds nothing.
  On DolphinBench's 600 tasks, the task's own sentence finds an answer-bearing message for 449 tasks
  on SQLite this way and for none the paper's way. A **boolean query** (AND, OR, NOT, parentheses)
  is matched as written, as the paper's is: on the DolphinBench histories every such query the
  model wrote returns exactly the paper reader's hits.
- **The SQL tables are the multi-session library's** (`sessions`, `turns`), with a `record` column
  of the original ACP messages added. The paper's single-thread `log` library, which its headline
  DolphinBench score used, has an `events` table instead; queries written for it do not run here.
- **Context addressed only to the assistant** stays in the original prompt record alongside the
  user’s message. The searchable user text excludes blocks marked `annotations.audience: ["assistant"]`.
- **An image or a link in a turn** is kept as `[image image/png]` or its name and address, so a turn
  that is only an image is still a turn; the bytes are in its `record`.
- **A file an agent read through the client** (`fs/read_text_file`) is a turn with the file's text,
  since that may be the only place the text crossed ACP.
- **A session is recorded under the agent's name** (`codex-acp/<id>`), from ACP's `initialize`, so
  two agents that share a journal never mix their sessions. ACP makes that name optional: for an
  agent that gives none, the host names it with `Tap.Agent`, and the record command uses the
  agent's command line.

`sessions_query` is served when the journal is a `memory.Querier`. The SQLite journal always is.
The PostgreSQL journal is one when the host gives it a role for the model's SQL (below).

## Ports

| Port | Methods | Who implements it |
| --- | --- | --- |
| `memory.Recorder` | `Append`, `Forget` | what a `Tap` writes the conversation to |
| `memory.Reader` | `Sessions`, `Search`, `Read` | what the tools read |
| `memory.Querier` | `Query`, `Schema` | a reader that also runs the model's SQL (optional) |
| `memory.Journal` | `Recorder` + `Reader` | the SQLite and PostgreSQL journals |

The tools need only a `Reader`. Another memory system can take the same turns as a `Recorder` and
serve its own recall tools over MCP, so systems can be compared with the same recorder, agent and
benchmark.

## Memory from a store that already holds the turns

A component that already keeps its conversations in PostgreSQL needs no recorder and no copy. It
publishes a view of its turns and a BM25 index on the view's text, in its own schema, and
`postgres.Over` reads them with the same search code as the journal:

```go
reader := postgres.Over(pool, postgres.Source{
    Relation: "pi_turns", Index: "pi_turns_bm25",
    SessionsIn: sessionsIn, // the sessions in a working directory, from ACP's session/list
})
tools := memory.NewServer(reader, cwd)
```

The view's columns are `id`, `session`, `seq`, `role`, `body`, `record` and `time_ms`, documented on
`postgres.Source`; the index is on exactly the expression the view gives `body`, over the
component's own table. The index runs that expression on every write the component makes, so it
must never fail. `TestOverAViewOfAnotherComponentsTable` builds such a view over a table of JSON
records, passes `memorytest.Reads` through it, and checks that the search uses the index. The
journal itself is read the same way, over its own table.

## The two journals

| | SQLite | PostgreSQL |
| --- | --- | --- |
| Ranking | FTS5 `bm25()` | `pg_textsearch` BM25 (same k1 and b), through its index |
| Stemming | Porter | PostgreSQL's `english` (Snowball), with its stop words |
| `sessions_query` | SQLite SQL | PostgreSQL SQL |
| Needs | nothing | PostgreSQL 17+, `pg_textsearch` preloaded |

The model writes a search the same way on both: words, of which any may match and each adds to the
rank; words in double quotes, which are required together in that order; `-word`, which excludes;
or a boolean query, matched as written. Words match in any of their forms.

SQLite's index is the paper's, and it matches the Node prototype's hit for hit given the same query. On DolphinBench's
600 tasks with annotated answers, searching with the task's own sentence puts an answer-bearing
message in the first 30 hits for 494 tasks on PostgreSQL and 449 on SQLite. On the 15 tasks where
the model's own queries were recorded it is 14 on both. `ACP_MEMORY_RECALL` reruns that measurement.

## Tenants and access

The library has no users, tenants or permissions. It uses the database handle and the
`context.Context` the host gives it, with unqualified table names. A host with tenants gives each
its own database, schema or role, or applies row-level security in its connection pool from the
principal in the context; `Tap.Context` carries that context to the journal.

## The model's SQL

`sessions_query` runs SQL a model wrote, so each journal decides what that SQL can reach.

- **SQLite** copies the working directory's entries into a private in-memory database and runs the
  query there, on a connection that can only read. It cannot reach the journal's file, another
  directory's entries, or anything else.
- **PostgreSQL** runs it as a role the host supplies: `journal.WithQueries(pool)`. Whatever that
  role can read, the model can read, so it should be a role made for this, with `SELECT` on
  `memory_entries` and nothing else. The query runs in a read-only transaction with a five-second
  limit, on a connection that is closed afterwards. Without that pool the agent gets search and
  read, and no SQL tools. The views show one working directory, but the role can name the table
  and read every directory's entries; a host that must keep them apart gives the role row-level
  security, or each its own database.

Every answer is bounded: 100 rows, 2,000 characters a cell, 100,000 bytes in all.

## Not here

A prompt cache that injects memories unasked, extraction and embeddings.

A deleted session is forgotten only if the recorder saw that session begin or load, because ACP's
`session/delete` does not say which working directory the session was in.

The recorder keeps the lines it has not yet written in memory, so a journal that stops answering
costs memory and never the agent's stream.

## PostgreSQL setup

`postgres.Open(ctx, url)` makes everything it needs and returns the journal. A host that makes its
tables in migrations runs `postgres.Schema(schema)` in one, after a superuser has made the extension
(`CREATE EXTENSION pg_textsearch`), and calls `postgres.New(pool, schema)` at runtime, which makes
nothing: the runtime role needs only `USAGE` on the schema and `SELECT`, `INSERT` and `DELETE` on
`memory_entries`.

## Tests

`go.work` joins the three modules for work here. Each adapter requires the core by commit, so
another repository imports them as they are.

```sh
go test . ./sqlite/... ./postgres/...

docker build -t acp-memory-pg postgres/testdata
docker run -d --rm --name acp-memory-pg -e POSTGRES_PASSWORD=test -p 55439:5432 acp-memory-pg
ACP_MEMORY_PG_URL=postgres://postgres:test@localhost:55439/postgres go test ./postgres/...
```

Four more checks need something that is not in this repository, and each is skipped without it:

- `ACP_MEMORY_WRITER` (and `ACP_MEMORY_READER`), an ACP agent's command: a real harness is told a
  random code, and a fresh session of the reader, asked only for the code, must find the tools and
  answer with it. It runs on either journal, and costs two short model turns.
- `ACP_MEMORY_TRAFFIC`, harness-ui's `traffic` directory: every recording of a real harness is sent
  through the recorder, and each prompt, streamed reply and tool call must be in the journal.
- `ACP_MEMORY_REPLAY`, the unpacked replay archive of harness-ui PR 293 with the model's recorded
  queries in `queries.json`: all 13,539 DolphinBench messages are recorded as the Node prototype
  recorded them; every boolean query returns the paper reader's hits for the query as written, and
  every plain query the same hits as the reference index given the same expression.
- `ACP_MEMORY_RECALL`, a corpus with known answers (`memorytest.Recall` gives its format): how
  many tasks get an answer-bearing message in the first 30 hits.

`pin.sh` points the adapters at the core's pushed commit; run it after a commit that changes the
core.

`sqlc generate` rebuilds `sqlite/db` and `postgres/db` from the `schema.sql` and `query.sql` beside
them. The search queries are written by hand in each adapter.
