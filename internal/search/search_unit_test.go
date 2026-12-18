package search

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"break-my-pipeline/internal/event"
)

// fakeBulk mimics OpenSearch's _bulk: a request containing an id with "BAD" in
// it is rejected as a whole with 400 (as real OpenSearch does for an over-long
// _id); anything else gets a 201 per action. It records each request's size.
func fakeBulk(t *testing.T, status int) (*Client, *[]int) {
	t.Helper()
	var mu sync.Mutex
	var sizes []int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		actions := strings.Count(string(body), `{"index"`)
		mu.Lock()
		sizes = append(sizes, actions/2) // two actions per change
		mu.Unlock()
		switch {
		case status != 200:
			http.Error(w, "boom", status)
		case strings.Contains(string(body), "BAD"):
			http.Error(w, `{"error":{"type":"action_request_validation_exception","reason":"id is too long"}}`, 400)
		default:
			items := make([]string, actions)
			for i := range items {
				items[i] = `{"index":{"status":201}}`
			}
			fmt.Fprintf(w, `{"errors":false,"items":[%s]}`, strings.Join(items, ","))
		}
	}))
	t.Cleanup(srv.Close)
	return New(srv.URL), &sizes
}

func ch(id string) event.Change {
	return event.Change{EventID: id, PageKey: "w:" + id, Version: 1, At: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
}

// One message that makes OpenSearch reject the WHOLE request must not block
// its neighbours: the bad one is reported permanent, the good ones are written.
func TestWholeRequestRejectionIsolated(t *testing.T) {
	c, _ := fakeBulk(t, 200)
	errs, err := c.Write(context.Background(), []event.Change{ch("good1"), ch("BAD"), ch("good2")})
	if err != nil {
		t.Fatalf("Write returned %v; a 400 caused by one record must not fail the whole call", err)
	}
	if errs[0] != nil || errs[2] != nil {
		t.Fatalf("good records not written: %v", errs)
	}
	if !errors.Is(errs[1], ErrPermanent) {
		t.Fatalf("bad record: %v, want ErrPermanent", errs[1])
	}
}

// A server-side failure is not the record's fault: keep it transient.
func TestServerErrorStaysTransient(t *testing.T) {
	c, _ := fakeBulk(t, 503)
	errs, err := c.Write(context.Background(), []event.Change{ch("a"), ch("b")})
	if err == nil || errs != nil {
		t.Fatalf("503 must be returned as an error (retry), got errs=%v err=%v", errs, err)
	}
}
