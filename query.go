package memory

import (
	"context"
	"encoding/json"
	"fmt"
	"time"
)

// Querier is a reader that also runs SQL the model writes, for sessions_query. A reader that is not
// one gives its agent the other three tools.
type Querier interface {
	// Query runs one read-only SELECT, in the journal's own SQL, over the view's sessions and
	// turns. It stops at QueryTimeout and answers with Rows, filled with Add.
	Query(ctx context.Context, v View, sql string) (Rows, error)
	// Schema is the SQL that describes sessions and turns to the model, and names the dialect.
	Schema() string
}

// What a query may cost: it is stopped at QueryTimeout, and its answer holds at most MaxRows rows,
// MaxCell characters of any one cell and MaxAnswer bytes in all.
const (
	QueryTimeout = 5 * time.Second
	MaxRows      = 100
	MaxCell      = 2000
	MaxAnswer    = 32_768
)

// Rows is the answer to a query.
type Rows struct {
	Columns   []string `json:"columns"`
	Rows      [][]any  `json:"rows"`
	Truncated bool     `json:"truncated,omitempty" jsonschema:"true when rows or long text cells were cut; narrow the query or read a citation"`

	size int
}

// Add appends a row within the answer's limits, cutting a long cell, and reports whether there is
// room for another row. A value that is not a number, a boolean, text or nil is shown as its JSON.
func (r *Rows) Add(row []any) bool {
	if len(r.Rows) >= MaxRows || r.size >= MaxAnswer {
		r.Truncated = true
		return false
	}
	for i, v := range row {
		var text string
		switch v := v.(type) {
		case nil, bool, int64, float64, int, int32, float32:
			r.size += 8
			continue
		case string:
			text = v
		case []byte:
			text = fmt.Sprintf("<%d bytes>", len(v))
		default:
			b, err := json.Marshal(v)
			if err != nil {
				b = fmt.Append(nil, v)
			}
			text = string(b)
		}
		if cut := Clip(text, MaxCell); cut != text {
			text, r.Truncated = cut, true
		}
		row[i] = text
		r.size += len(text)
	}
	r.Rows = append(r.Rows, row)
	return true
}

// Clip is the first n characters of s.
func Clip(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for i := range s {
		if n == 0 {
			return s[:i]
		}
		n--
	}
	return s
}
