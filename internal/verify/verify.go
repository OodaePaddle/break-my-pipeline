// Package verify compares what went into Postgres with what ended up in OpenSearch.
package verify

import (
	"slices"

	"break-my-pipeline/internal/event"
)

type Report struct {
	Missing     []string // in Postgres, not in "changes": LOST
	Extra       []string // in "changes", not in Postgres: should be impossible
	StalePages  []string // page missing from "pages", or not at its newest version
	Redelivered int      // changes written more than once (_version > 1): harmless duplicates that were absorbed
}

// Passed is true when nothing was lost, invented, or left stale.
// Redelivery alone does not fail a run: it is what the design absorbs.
func (r Report) Passed() bool {
	return len(r.Missing) == 0 && len(r.Extra) == 0 && len(r.StalePages) == 0
}

// Compare checks the search index against the source of truth (want).
// changes maps event id -> _version; pages maps page key -> stored version.
func Compare(want []event.Change, changes map[string]int, pages map[string]int64) Report {
	var r Report
	wantIDs := make(map[string]bool, len(want))
	newest := map[string]int64{} // page key -> highest version we expect
	for _, c := range want {
		wantIDs[c.EventID] = true
		if c.Version > newest[c.PageKey] {
			newest[c.PageKey] = c.Version
		}
		if _, ok := changes[c.EventID]; !ok {
			r.Missing = append(r.Missing, c.EventID)
		}
	}
	for id, v := range changes {
		if !wantIDs[id] {
			r.Extra = append(r.Extra, id)
		}
		if v > 1 {
			r.Redelivered++
		}
	}
	for page, v := range newest {
		if pages[page] != v { // absent pages read as 0, so they differ too
			r.StalePages = append(r.StalePages, page)
		}
	}
	slices.Sort(r.Missing)
	slices.Sort(r.Extra)
	slices.Sort(r.StalePages)
	return r
}
