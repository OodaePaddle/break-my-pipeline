package stream

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

type got struct{ id, data string }

func collect(t *testing.T, url, last string) ([]got, error) {
	t.Helper()
	var out []got
	err := Read(context.Background(), url, last, func(id string, data []byte) error {
		out = append(out, got{id, string(data)})
		return nil
	})
	return out, err
}

func TestReadEvents(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, ":comment\n\nevent: message\nid: 1\ndata: {\"a\":1}\n\nid: 2\ndata: {\"b\":2}\n\n")
	}))
	defer srv.Close()
	evs, err := collect(t, srv.URL, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) != 2 || evs[0] != (got{"1", `{"a":1}`}) || evs[1] != (got{"2", `{"b":2}`}) {
		t.Fatalf("got %+v", evs)
	}
}

func TestReadSendsLastEventID(t *testing.T) {
	var lastID, ua string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lastID, ua = r.Header.Get("Last-Event-ID"), r.Header.Get("User-Agent")
	}))
	defer srv.Close()
	if _, err := collect(t, srv.URL, "abc"); err != nil {
		t.Fatal(err)
	}
	if lastID != "abc" || ua == "" || strings.Contains(ua, "@") {
		t.Fatalf("Last-Event-ID=%q User-Agent=%q", lastID, ua)
	}
}

func TestReadLongLine(t *testing.T) {
	long := strings.Repeat("x", 200*1024)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, "id: 1\ndata: %s\n\n", long)
	}))
	defer srv.Close()
	evs, err := collect(t, srv.URL, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) != 1 || evs[0].data != long {
		t.Fatalf("long line not intact: %d events", len(evs))
	}
}

func TestReadBadStatus(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "nope", 503)
	}))
	defer srv.Close()
	if _, err := collect(t, srv.URL, ""); err == nil {
		t.Fatal("want error for 503")
	}
}
