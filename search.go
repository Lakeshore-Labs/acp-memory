package memory

import (
	"strings"
	"unicode"
)

// SearchSyntax is how a model writes a query, on every journal.
const SearchSyntax = `Write the words to look for: turns with more of them, and with the rarer ones, come first, and not every word has to match. Put words in "double quotes" to require them together in that order, and write -word to exclude a word. Or write a boolean query with AND, OR, NOT and parentheses, which is matched as written: "July 26" OR "7/26". Words match in any form: test finds tests and testing.`

// Query is a search as [SearchSyntax] describes it, taken apart for a journal to run.
type Query struct {
	Words    []string // wanted: any of them matches, and each adds to the rank
	Phrases  []string // required: the words together, in order, each in any of its forms
	Excluded []string // an entry with one of these is left out
	// Boolean is a query that uses AND, OR, NOT or parentheses outside quotes. A journal matches it
	// as written, as the paper's reader passes the model's FTS5 query on unchanged, and ranks the
	// matches by all its words and phrases.
	Boolean bool
}

// ParseQuery reads a query. The operators a model writes out of habit are understood too: OR and
// AND between words mean nothing more than the words, NOT before a word excludes it, and a
// trailing * is dropped. A word with no letter or digit in it is ignored.
func ParseQuery(s string) Query {
	var q Query
	exclude := false
	for s = strings.TrimSpace(s); s != ""; s = strings.TrimSpace(s) {
		var token string
		quoted := s[0] == '"'
		if end := strings.IndexByte(s[1:], '"'); quoted && end >= 0 {
			token, s = s[1:end+1], s[end+2:]
		} else {
			end := strings.IndexFunc(s, unicode.IsSpace)
			if end < 0 {
				end = len(s)
			}
			token, s = s[:end], s[end:]
			quoted = false
		}
		switch {
		case quoted && searchable(token):
			if exclude {
				q.Excluded = append(q.Excluded, token)
			} else {
				q.Phrases = append(q.Phrases, token)
			}
		case quoted:
		case token == "OR" || token == "AND":
			q.Boolean = true
			continue
		case token == "NOT":
			q.Boolean, exclude = true, true
			continue
		case strings.HasPrefix(token, "(") || strings.HasSuffix(token, ")"):
			q.Boolean = true
			if inner := strings.Trim(token, "()"); inner != "" {
				s = inner + " " + s
			}
			continue
		case strings.HasPrefix(token, "-") && searchable(token):
			q.Excluded = append(q.Excluded, token[1:])
		case searchable(token):
			token = strings.TrimRight(strings.Trim(token, `"`), "*")
			if exclude {
				q.Excluded = append(q.Excluded, token)
			} else {
				q.Words = append(q.Words, token)
			}
		}
		exclude = false
	}
	return q
}

func searchable(token string) bool {
	return strings.IndexFunc(token, func(r rune) bool { return unicode.IsLetter(r) || unicode.IsDigit(r) }) >= 0
}
