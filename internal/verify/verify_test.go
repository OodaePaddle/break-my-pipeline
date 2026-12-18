package verify

import (
	"slices"
	"testing"

	"break-my-pipeline/internal/event"
)

func want() []event.Change {
	return []event.Change{
		{EventID: "e1", PageKey: "w:A", Version: 1},
		{EventID: "e2", PageKey: "w:B", Version: 2},
		{EventID: "e3", PageKey: "w:A", Version: 3},
	}
}

func goodChanges() map[string]int { return map[string]int{"e1": 1, "e2": 1, "e3": 1} }
func goodPages() map[string]int64 { return map[string]int64{"w:A": 3, "w:B": 2} }

func TestClean(t *testing.T) {
	r := Compare(want(), goodChanges(), goodPages())
	if !r.Passed() || r.Redelivered != 0 {
		t.Fatalf("%+v", r)
	}
}

func TestMissing(t *testing.T) {
	c := goodChanges()
	delete(c, "e2")
	r := Compare(want(), c, goodPages())
	if r.Passed() || !slices.Equal(r.Missing, []string{"e2"}) {
		t.Fatalf("%+v", r)
	}
}

func TestExtra(t *testing.T) {
	c := goodChanges()
	c["ghost"] = 1
	r := Compare(want(), c, goodPages())
	if r.Passed() || !slices.Equal(r.Extra, []string{"ghost"}) {
		t.Fatalf("%+v", r)
	}
}

func TestStalePage(t *testing.T) {
	p := goodPages()
	p["w:A"] = 1 // should be 3
	r := Compare(want(), goodChanges(), p)
	if r.Passed() || !slices.Equal(r.StalePages, []string{"w:A"}) {
		t.Fatalf("%+v", r)
	}
	delete(p, "w:B") // a page that is absent is stale too
	r = Compare(want(), goodChanges(), p)
	if !slices.Equal(r.StalePages, []string{"w:A", "w:B"}) {
		t.Fatalf("%+v", r)
	}
}

func TestRedelivered(t *testing.T) {
	c := goodChanges()
	c["e1"], c["e3"] = 2, 3
	r := Compare(want(), c, goodPages())
	if !r.Passed() || r.Redelivered != 2 {
		t.Fatalf("%+v", r)
	}
}
