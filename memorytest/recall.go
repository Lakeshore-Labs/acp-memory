package memorytest

import (
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"testing"
	"time"

	memory "github.com/Lakeshore-Labs/acp-memory"
)

// Recall measures a journal's search on a corpus whose answers are known. The file is JSON:
//
//	{"personas": {"alex": {"messages": ["..."], "tasks": [{"id": "006", "sources": [271],
//	  "queries": {"task": ["..."], "model": ["...", "..."]}}]}}}
//
// A task's sources are the messages, counted from 1, that hold what it needs. For each kind of
// query, a task counts as found when any of its queries puts a source among the first 30 hits. The
// result is logged, and returned as found and asked per kind.
func Recall(t *testing.T, j memory.Journal, file string) map[string][2]int {
	data, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	var corpus struct {
		Personas map[string]struct {
			Messages []string
			Tasks    []struct {
				ID      string
				Sources []int
				Queries map[string][]string
			}
		}
	}
	if err := json.Unmarshal(data, &corpus); err != nil {
		t.Fatal(err)
	}
	total, failed := map[string][2]int{}, 0
	for name, persona := range corpus.Personas {
		cwd := fmt.Sprintf("/recall/%s-%d", name, time.Now().UnixNano())
		for _, body := range persona.Messages { // one session, so that a turn's seq is its message's place, from 0
			if _, err := j.Append(t.Context(), memory.Entry{Cwd: cwd, Session: name, Role: "user", Body: body, Record: "[]", Time: time.Now()}); err != nil {
				t.Fatal(err)
			}
		}
		v := memory.View{Cwd: cwd, Before: time.Now().Add(time.Hour)}
		for _, task := range persona.Tasks {
			source := map[int]bool{}
			for _, s := range task.Sources {
				source[s] = true
			}
			for kind, queries := range task.Queries {
				found := 0
				for _, query := range queries {
					hits, err := j.Search(t.Context(), v, query, memory.SearchFilter{Limit: 30})
					if err != nil {
						failed++
					}
					for _, h := range hits {
						if source[h.Seq+1] {
							found = 1
						}
					}
				}
				n := total[kind]
				total[kind] = [2]int{n[0] + found, n[1] + 1}
			}
		}
	}
	kinds := make([]string, 0, len(total))
	for kind := range total {
		kinds = append(kinds, kind)
	}
	sort.Strings(kinds)
	for _, kind := range kinds {
		n := total[kind]
		t.Logf("%s queries: a source message in the first 30 hits for %d of %d tasks (%.0f%%)", kind, n[0], n[1], 100*float64(n[0])/float64(n[1]))
	}
	if failed > 0 {
		t.Logf("%d queries were refused", failed)
	}
	return total
}
