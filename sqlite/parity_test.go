package sqlite

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	memory "github.com/Lakeshore-Labs/acp-memory"
	"github.com/ncruces/go-sqlite3/driver"
	"github.com/ncruces/go-sqlite3/ext/fts5"
)

// The Node prototype's own journals of DolphinBench, captured over ACP for harness-ui PR 293, are the
// reference. Every message in them is sent through this recorder as the ACP prompt it was, and then
// each search query the model wrote in the scored runs is put to both indexes, as the FTS5 expression
// this journal makes of it: the same entries must come back in the same order. ACP_MEMORY_REPLAY is the unpacked replay archive, with the queries in
// queries.json.
func TestSearchMatchesTheReferenceJournals(t *testing.T) {
	dir := os.Getenv("ACP_MEMORY_REPLAY")
	if dir == "" {
		t.Skip("set ACP_MEMORY_REPLAY to the unpacked replay archive of harness-ui PR 293")
	}
	var queries []string
	data, err := os.ReadFile(filepath.Join(dir, "queries.json"))
	if err != nil || json.Unmarshal(data, &queries) != nil {
		t.Fatal("queries.json: ", err)
	}
	for _, persona := range []string{"alex", "morgan", "riley"} {
		t.Run(persona, func(t *testing.T) {
			reference, err := driver.Open("file:"+filepath.Join(dir, "run", "data", persona+"-base.sqlite")+"?mode=ro", fts5.Register)
			if err != nil {
				t.Fatal(err)
			}
			defer reference.Close()
			j, err := Open(filepath.Join(t.TempDir(), "journal.sqlite"))
			if err != nil {
				t.Fatal(err)
			}
			defer j.Close()

			// Capture: the recorded session/prompt requests, through the tap, in order.
			const cwd, session = "/work/dolphin", "base"
			tap := &memory.Tap{Journal: j, OnError: func(err error) { t.Error(err) }}
			toAgent, fromAgent := tap.ToAgent(discard{}), &lines{}
			agent := tap.FromAgent(fromAgent)
			buf := make([]byte, 1<<12)
			answer := func(id int, result string) {
				fromAgent.data = fmt.Appendf(fromAgent.data, `{"jsonrpc":"2.0","id":%d,"result":%s}`+"\n", id, result)
				for len(fromAgent.data) > 0 {
					agent.Read(buf)
				}
			}
			fmt.Fprintf(toAgent, `{"jsonrpc":"2.0","id":0,"method":"session/new","params":{"cwd":%q,"mcpServers":[]}}`+"\n", cwd)
			answer(0, fmt.Sprintf(`{"sessionId":%q}`, session))
			rows, err := reference.Query(`SELECT e.id, json_set(e.record -> '$.data.params', '$.sessionId', ?), m.body
				FROM entries e JOIN pi_memory_messages m ON m.entry_id = e.id ORDER BY e.id`, session)
			if err != nil {
				t.Fatal(err)
			}
			var ids []int64     // the reference's entry ids, in order
			var bodies []string // and the text it indexed for each
			for rows.Next() {
				var id int64
				var params, body string
				if err := rows.Scan(&id, &params, &body); err != nil {
					t.Fatal(err)
				}
				ids, bodies = append(ids, id), append(bodies, body)
				fmt.Fprintf(toAgent, `{"jsonrpc":"2.0","id":%d,"method":"session/prompt","params":%s}`+"\n", len(ids), params)
				answer(len(ids), `{"stopReason":"end_turn"}`)
			}
			rows.Close()
			tap.Close()

			scope := cwd
			v := memory.View{Cwd: scope, Before: time.Now().Add(time.Hour)}
			entries, err := j.Read(t.Context(), v, session, 0, 1<<30, 1<<30)
			if err != nil || len(entries) != len(ids) {
				t.Fatalf("recorded %d of %d messages: %v", len(entries), len(ids), err)
			}
			ours := map[int]int64{} // this journal's seq to the reference's id
			for i, e := range entries {
				ours[e.Seq] = ids[i]
				if e.Body != bodies[i] || e.Role != "user" {
					t.Fatalf("message %d differs:\n got %q\nwant %q", i, e.Body, bodies[i])
				}
			}

			// Search: BM25 then id, 30 hits, as both readers are written. The reference is given the
			// model's query as it wrote it, as the paper's reader passes it to FTS5.
			reference30 := func(match string) ([]int64, error) {
				rows, err := reference.Query(`SELECT rowid FROM pi_memory_terms WHERE pi_memory_terms MATCH ? ORDER BY bm25(pi_memory_terms), rowid LIMIT 30`, match)
				if err != nil {
					return nil, err
				}
				defer rows.Close()
				var ids []int64
				for rows.Next() {
					var id int64
					rows.Scan(&id)
					ids = append(ids, id)
				}
				return ids, rows.Err()
			}
			var boolean, sameAsWritten, plain, sameAsRewritten, unreadable int
			for _, query := range queries {
				hits, err := j.Search(t.Context(), v, query, memory.SearchFilter{Limit: 30})
				if err != nil {
					t.Errorf("query %q: %v", query, err)
					continue
				}
				var got []int64
				for _, h := range hits {
					got = append(got, ours[h.Seq])
				}
				asWritten, err := reference30(query)
				switch {
				case err != nil:
					unreadable++ // not FTS5: this journal searched for its words
				case memory.ParseQuery(query).Boolean:
					// A boolean query means what the model wrote, on both.
					boolean++
					if slices.Equal(got, asWritten) {
						sameAsWritten++
					} else {
						t.Errorf("boolean query %q:\n got %v\nwant %v", query, got, asWritten)
					}
				default:
					// Plain words are ranked by any of them here, and needed all of them in the
					// paper: a deliberate difference. The index is checked with the same expression.
					plain++
					rewritten, err := reference30(expression(query))
					if err != nil || !slices.Equal(got, rewritten) {
						t.Errorf("plain query %q: the indexes differ: %v", query, err)
						continue
					}
					sameAsRewritten++
				}
			}
			t.Logf("%d messages recorded identically. Boolean queries: %d of %d the same as the paper's reader. Plain queries: %d, all ranked by any word (%d the same as the reference index given that query). Not FTS5: %d, searched as words.",
				len(ids), sameAsWritten, boolean, plain, sameAsRewritten, unreadable)
		})
	}
}

type discard struct{}

func (discard) Write(p []byte) (int, error) { return len(p), nil }

type lines struct{ data []byte }

func (l *lines) Read(p []byte) (int, error) {
	n := copy(p, l.data)
	l.data = l.data[n:]
	return n, nil
}
