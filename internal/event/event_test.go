package event

import (
	"errors"
	"testing"
)

const sampleEdit = `{"meta":{"id":"abc-123","domain":"en.wikipedia.org"},"type":"edit","wiki":"enwiki","title":"Boston","user":"Alice","comment":"fix typo","timestamp":1765800000}`

func TestParseEdit(t *testing.T) {
	c, err := ParseWiki([]byte(sampleEdit))
	if err != nil {
		t.Fatal(err)
	}
	if c.PageKey != "enwiki:Boston" || c.EventID != "abc-123" || c.Editor != "Alice" || c.Comment != "fix typo" {
		t.Fatalf("unexpected change: %+v", c)
	}
	if c.At.Unix() != 1765800000 {
		t.Fatalf("bad time: %v", c.At)
	}
}

func TestParseSkips(t *testing.T) {
	cases := map[string]string{
		"log":        `{"meta":{"id":"1","domain":"en.wikipedia.org"},"type":"log","wiki":"enwiki","title":"X"}`,
		"categorize": `{"meta":{"id":"2","domain":"en.wikipedia.org"},"type":"categorize","wiki":"enwiki","title":"X"}`,
		"canary":     `{"meta":{"id":"3","domain":"canary"},"type":"edit","wiki":"enwiki","title":"X"}`,
	}
	for name, in := range cases {
		if _, err := ParseWiki([]byte(in)); !errors.Is(err, ErrSkip) {
			t.Errorf("%s: want ErrSkip, got %v", name, err)
		}
	}
}

func TestParseBadJSON(t *testing.T) {
	_, err := ParseWiki([]byte("{not json"))
	if err == nil || errors.Is(err, ErrSkip) {
		t.Fatalf("want a non-skip error, got %v", err)
	}
}

func TestGenerate(t *testing.T) {
	a, b := Generate(10000), Generate(10000)
	ids, pages := map[string]bool{}, map[string]bool{}
	for i := range a {
		if a[i] != b[i] {
			t.Fatalf("not deterministic at %d", i)
		}
		ids[a[i].EventID] = true
		pages[a[i].PageKey] = true
	}
	if len(ids) != 10000 || len(pages) != 200 {
		t.Fatalf("got %d ids, %d pages", len(ids), len(pages))
	}
	if a[0].EventID != "test-000001" {
		t.Fatalf("first id %s", a[0].EventID)
	}
}
