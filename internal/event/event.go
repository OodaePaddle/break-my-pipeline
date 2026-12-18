// Package event defines the one shape of data that flows through the pipeline.
package event

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// Change is one edit to one page. It is what Postgres stores in the outbox,
// what Kafka carries, and what OpenSearch indexes.
type Change struct {
	EventID string    `json:"event_id"`
	PageKey string    `json:"page_key"`
	Wiki    string    `json:"wiki"`
	Title   string    `json:"title"`
	Editor  string    `json:"editor"`
	Comment string    `json:"comment"`
	Version int64     `json:"version"`
	At      time.Time `json:"at"`
}

// ErrSkip means the stream event is valid but is not an edit we store.
var ErrSkip = errors.New("event skipped")

type wikiEvent struct {
	Meta struct {
		ID     string `json:"id"`
		Domain string `json:"domain"`
	} `json:"meta"`
	Type      string `json:"type"`
	Wiki      string `json:"wiki"`
	Title     string `json:"title"`
	User      string `json:"user"`
	Comment   string `json:"comment"`
	Timestamp int64  `json:"timestamp"`
}

// ParseWiki converts a Wikimedia recentchange JSON event into a Change.
// Non-edits (log, categorize) and the "canary" test domain return ErrSkip.
func ParseWiki(data []byte) (Change, error) {
	var w wikiEvent
	if err := json.Unmarshal(data, &w); err != nil {
		return Change{}, fmt.Errorf("parse wiki event: %w", err)
	}
	if w.Meta.Domain == "canary" || (w.Type != "edit" && w.Type != "new") {
		return Change{}, ErrSkip
	}
	return Change{
		EventID: w.Meta.ID,
		PageKey: w.Wiki + ":" + w.Title,
		Wiki:    w.Wiki,
		Title:   w.Title,
		Editor:  w.User,
		Comment: w.Comment,
		At:      time.Unix(w.Timestamp, 0).UTC(),
	}, nil
}

// Generate makes n fake changes, the same every time, spread over 200 pages.
func Generate(n int) []Change {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	out := make([]Change, n)
	for i := 0; i < n; i++ {
		title := fmt.Sprintf("Page_%03d", i%200)
		out[i] = Change{
			EventID: fmt.Sprintf("test-%06d", i+1),
			PageKey: "testwiki:" + title,
			Wiki:    "testwiki",
			Title:   title,
			Editor:  fmt.Sprintf("editor%d", i%17),
			Comment: fmt.Sprintf("generated edit %d", i+1),
			At:      base.Add(time.Duration(i) * time.Second),
		}
	}
	return out
}
