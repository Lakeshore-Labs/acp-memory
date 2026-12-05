// Package memory records what an agent says over ACP and lets a later session search it and read
// it again. The log is kept as it was observed and indexed with full-text search; no model extracts
// or summarizes anything. The tools follow the multi-session library of Hatchery's "The Bitter
// Lesson for Agent Memory": list the past sessions, search them, read a window of turns, and query
// them with SQL.
//
// A host wraps the agent's two ACP streams with a [Tap], gives the agent the tools of [NewServer]
// through ACP's mcpServers, and picks a [Journal]: package sqlite or package postgres.
package memory

import (
	"context"
	"errors"
	"time"
)

// Entry is one turn of a session: a prompt, a reply, or a tool call with its result.
type Entry struct {
	ID      int64  // the journal's own; set by Append
	Cwd     string // the session's working directory, as ACP's session/new gave it
	Session string // ACP's sessionId
	Seq     int    // the turn's place in its session, from 0; set by Append
	Role    string // "user", "assistant" or "tool"
	Body    string // the text that is searched
	Record  string // a JSON array of the ACP messages this entry was read from, byte for byte
	Time    time.Time
}

// View is what one agent session may read: the sessions recorded in its working directory before
// it began. A session does not find itself, which it has in front of it.
type View struct {
	Cwd    string
	Before time.Time // only turns recorded before this
}

// Session is a past session, as sessions_list shows it.
type Session struct {
	ID      string
	Index   int       // its place among the working directory's sessions, from 1, oldest first
	Time    time.Time // when its first turn was recorded
	Turns   int
	Preview string // its first turn, as "role: text", cut short
}

// SessionFilter narrows a list of sessions.
type SessionFilter struct {
	From, To time.Time // by the time of the first turn, inclusive; zero is no bound
	Offset   int
	Limit    int
}

// Sessions is a page of sessions, with how many there are in all.
type Sessions struct {
	Total    int
	Sessions []Session
}

// SearchFilter narrows a search.
type SearchFilter struct {
	Sessions []string  // only these sessions; none is all of them
	From, To time.Time // by the turn's time, inclusive; zero is no bound
	Role     string    // only turns of this role; "" is any
	Limit    int
}

// Hit is a search result: where the match is, when, and the words around it with the matched ones
// in [brackets].
type Hit struct {
	Session string
	Seq     int
	Role    string
	Time    time.Time
	Score   float64 // the journal's BM25 rank: a lower score is a better match
	Snippet string
}

// ErrNotFound is what Read returns for a session that the view does not hold.
var ErrNotFound = errors.New("memory: no such session in this working directory")

// Recorder is what a Tap writes to: a Journal, or any memory system that takes a conversation's
// turns as they happen, such as an adapter to another system's own write API.
type Recorder interface {
	Append(ctx context.Context, e Entry) (Entry, error)
	Forget(ctx context.Context, cwd, session string) error
}

// Reader is what the tools read: the sessions a view holds, searched and read back. A journal is
// one; so is a harness's own store of its conversations, read in place, with nothing recorded twice.
type Reader interface {
	// Sessions lists the view's sessions, oldest first.
	Sessions(ctx context.Context, v View, f SessionFilter) (Sessions, error)
	// Search ranks the view's turns by BM25 against query, best first. The query is written as
	// [SearchSyntax] says; [ParseQuery] reads it.
	Search(ctx context.Context, v View, query string, f SearchFilter) ([]Hit, error)
	// Read is the turns of one session from seq from to seq to, inclusive, at most limit of them.
	Read(ctx context.Context, v View, session string, from, to, limit int) ([]Entry, error)
}

// Journal stores the turns of sessions and searches them: what a Tap records to, and what the tools
// read. Sessions in the same working directory share memory; the view every read takes names it.
type Journal interface {
	Recorder
	Reader
}
