//go:build integration

package store

import (
	"context"
	"encoding/json"
	"os"
	"testing"

	"break-my-pipeline/internal/event"
)

func newTestStore(t *testing.T) *Store {
	t.Helper()
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		dsn = "postgres://postgres:postgres@localhost:5432/bmp"
	}
	s, err := New(context.Background(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	if _, err := s.pool.Exec(context.Background(), "TRUNCATE pages, outbox, stream_position"); err != nil {
		t.Fatal(err)
	}
	return s
}

func TestSaveWritesBoth(t *testing.T) {
	ctx := context.Background()
	s := newTestStore(t)
	c := event.Generate(1)[0]
	if ok, err := s.Save(ctx, c, "pos-1"); err != nil || !ok {
		t.Fatalf("Save: inserted=%v err=%v", ok, err)
	}
	var outboxID, pageVersion int64
	var payload []byte
	if err := s.pool.QueryRow(ctx, "SELECT id, payload FROM outbox WHERE event_id=$1", c.EventID).Scan(&outboxID, &payload); err != nil {
		t.Fatal(err)
	}
	if err := s.pool.QueryRow(ctx, "SELECT version FROM pages WHERE page_key=$1", c.PageKey).Scan(&pageVersion); err != nil {
		t.Fatal(err)
	}
	var got event.Change
	if err := json.Unmarshal(payload, &got); err != nil {
		t.Fatal(err)
	}
	if got.Version != outboxID || pageVersion != outboxID {
		t.Fatalf("versions differ: payload=%d page=%d outbox.id=%d", got.Version, pageVersion, outboxID)
	}
}

func TestSaveDuplicate(t *testing.T) {
	ctx := context.Background()
	s := newTestStore(t)
	c := event.Generate(1)[0]
	if _, err := s.Save(ctx, c, "p"); err != nil {
		t.Fatal(err)
	}
	ok, err := s.Save(ctx, c, "p")
	if err != nil || ok {
		t.Fatalf("second Save: inserted=%v err=%v", ok, err)
	}
	var n int
	s.pool.QueryRow(ctx, "SELECT count(*) FROM outbox").Scan(&n)
	if n != 1 {
		t.Fatalf("outbox has %d rows", n)
	}
}

func TestPositionSaved(t *testing.T) {
	ctx := context.Background()
	s := newTestStore(t)
	if got, err := s.LastEventID(ctx); err != nil || got != "" {
		t.Fatalf("empty store: %q %v", got, err)
	}
	if _, err := s.Save(ctx, event.Generate(1)[0], "pos-42"); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.LastEventID(ctx); got != "pos-42" {
		t.Fatalf("got %q", got)
	}
}
