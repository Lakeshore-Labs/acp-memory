package sqlite

import (
	"path/filepath"
	"strings"
	"testing"
)

// A search starts from the full-text index. Given a time index, SQLite's planner started from the
// working directory's turns and tested the match on each, and a search of 3,000 turns took 3s.
func TestSearchStartsFromTheFullTextIndex(t *testing.T) {
	j, err := Open(filepath.Join(t.TempDir(), "journal.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	where := []string{"memory_fts MATCH ?", "e.cwd = ?", "e.time_ms < ?", "e.time_ms BETWEEN ? AND ?", "e.role = ?"}
	rows, err := j.db.Query("EXPLAIN QUERY PLAN "+searchSQL(where), "kiln", "/c", 1, 0, 2, "user", 30)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var steps []string
	for rows.Next() {
		var id, parent, unused int
		var detail string
		rows.Scan(&id, &parent, &unused, &detail)
		steps = append(steps, detail)
	}
	if len(steps) == 0 || !strings.Contains(steps[0], "memory_fts VIRTUAL TABLE") {
		t.Fatalf("the search does not start from the full-text index: %q", steps)
	}
}
