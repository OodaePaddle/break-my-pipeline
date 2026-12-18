//go:build integration

package search

import (
	"context"
	"errors"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"break-my-pipeline/internal/event"
)

func newTestClient(t *testing.T) *Client {
	t.Helper()
	url := os.Getenv("OPENSEARCH_URL")
	if url == "" {
		url = "http://localhost:9200"
	}
	c := New(url)
	ctx := context.Background()
	for _, idx := range []string{"changes", "pages"} {
		req, _ := http.NewRequestWithContext(ctx, http.MethodDelete, url+"/"+idx, nil)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
	}
	if err := c.EnsureIndexes(ctx); err != nil {
		t.Fatal(err)
	}
	return c
}

func change(id, page string, version int64) event.Change {
	return event.Change{EventID: id, PageKey: page, Wiki: "w", Title: page, Editor: "e",
		Comment: "c", Version: version, At: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
}

func TestWriteTwice(t *testing.T) {
	ctx := context.Background()
	c := newTestClient(t)
	ch := []event.Change{change("e1", "w:A", 101)}
	for i := 0; i < 2; i++ {
		errs, err := c.Write(ctx, ch)
		if err != nil || errs[0] != nil {
			t.Fatalf("write %d: %v %v", i, err, errs)
		}
	}
	v, err := c.ChangeVersions(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(v) != 1 || v["e1"] != 2 {
		t.Fatalf("changes = %v, want one doc with _version 2", v)
	}
}

func TestOlderDoesNotOverwrite(t *testing.T) {
	ctx := context.Background()
	c := newTestClient(t)
	if errs, err := c.Write(ctx, []event.Change{change("e103", "w:A", 103)}); err != nil || errs[0] != nil {
		t.Fatal(err, errs)
	}
	errs, err := c.Write(ctx, []event.Change{change("e102", "w:A", 102)})
	if err != nil || errs[0] != nil {
		t.Fatalf("older write must not error: %v %v", err, errs)
	}
	p, err := c.PageVersions(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if p["w:A"] != 103 {
		t.Fatalf("pages = %v, want w:A at 103", p)
	}
}

func TestMappingRejection(t *testing.T) {
	ctx := context.Background()
	c := newTestClient(t)
	bad := change("bad", "w:B", 201)
	bad.At = time.Date(3000, 1, 1, 0, 0, 0, 0, time.UTC) // beyond the date_nanos range (2262)
	good := change("good", "w:C", 202)
	errs, err := c.Write(ctx, []event.Change{bad, good})
	if err != nil {
		t.Fatal(err)
	}
	if !errors.Is(errs[0], ErrPermanent) {
		t.Fatalf("bad item: %v, want ErrPermanent", errs[0])
	}
	if errs[1] != nil {
		t.Fatalf("good item: %v", errs[1])
	}
	v, _ := c.ChangeVersions(ctx)
	if _, ok := v["good"]; !ok || len(v) != 1 {
		t.Fatalf("changes = %v, want only 'good'", v)
	}
}

// Real OpenSearch rejects the whole _bulk request when one _id is over 512
// bytes. That one record must be permanent and its neighbour still written.
func TestOverlongIDIsolated(t *testing.T) {
	ctx := context.Background()
	c := newTestClient(t)
	bad := change(strings.Repeat("x", 600), "w:D", 301)
	good := change("good", "w:E", 302)
	errs, err := c.Write(ctx, []event.Change{bad, good})
	if err != nil {
		t.Fatal(err)
	}
	if !errors.Is(errs[0], ErrPermanent) || errs[1] != nil {
		t.Fatalf("errs = %v, want [ErrPermanent, nil]", errs)
	}
	if v, _ := c.ChangeVersions(ctx); len(v) != 1 || v["good"] != 1 {
		t.Fatalf("changes = %v, want only 'good'", v)
	}
}
