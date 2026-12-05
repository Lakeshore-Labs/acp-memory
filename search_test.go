package memory

import (
	"reflect"
	"testing"
)

func TestParseQuery(t *testing.T) {
	for query, want := range map[string]Query{
		`metrics-router "log.Fatal" -gofmt`:       {Words: []string{"metrics-router"}, Phrases: []string{"log.Fatal"}, Excluded: []string{"gofmt"}},
		`brunch OR "January 8, 2028" AND Central`: {Words: []string{"brunch", "Central"}, Phrases: []string{"January 8, 2028"}, Boolean: true},
		`deploy* NOT staging NOT "dry run" #4208`: {Words: []string{"deploy", "#4208"}, Excluded: []string{"staging", "dry run"}, Boolean: true},
		`(amber OR cedar) AND pine`:               {Words: []string{"amber", "cedar", "pine"}, Boolean: true},
		`an "unfinished phrase`:                   {Words: []string{"an", "unfinished", "phrase"}},
		` -- ? "" * `:                             {},
	} {
		if got := ParseQuery(query); !reflect.DeepEqual(got, want) {
			t.Errorf("%s:\n got %+v\nwant %+v", query, got, want)
		}
	}
}
