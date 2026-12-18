//go:build integration

package main

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

const brokers = "localhost:9092"

// copiesOnMainTopic counts messages on page-changes with this key and value.
// It reads from the start up to the end offsets at the moment it is called, so
// it still finishes while the live ingester keeps adding new messages.
func copiesOnMainTopic(ctx context.Context, t *testing.T, key, value string) int {
	t.Helper()
	admin, err := kgo.NewClient(kgo.SeedBrokers(brokers))
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	ends, err := kadm.NewClient(admin).ListEndOffsets(ctx, mainTopic)
	if err != nil {
		t.Fatal(err)
	}
	remaining := map[int32]int64{} // partition -> end offset still to reach
	ends.Each(func(lo kadm.ListedOffset) {
		if lo.Err == nil && lo.Offset > 0 {
			remaining[lo.Partition] = lo.Offset
		}
	})

	cons, err := kgo.NewClient(kgo.SeedBrokers(brokers), kgo.ConsumeTopics(mainTopic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer cons.Close()
	n := 0
	for len(remaining) > 0 && ctx.Err() == nil {
		fetches := cons.PollFetches(ctx)
		fetches.EachRecord(func(r *kgo.Record) {
			end, ok := remaining[r.Partition]
			if !ok || r.Offset >= end {
				return
			}
			if string(r.Key) == key && string(r.Value) == value {
				n++
			}
			if r.Offset+1 >= end {
				delete(remaining, r.Partition)
			}
		})
	}
	return n
}

func TestReplay(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	// A unique record, so earlier runs of this test cannot interfere. It is a
	// valid change (with a timestamp), so a running indexer accepts it instead
	// of dead-lettering it again, which would make the replay look repeated.
	key := fmt.Sprintf("test:replay-%d", time.Now().UnixNano())
	value := fmt.Sprintf(`{"event_id":"%s","page_key":"%s","wiki":"test","title":"t","editor":"e","comment":"c","version":1,"at":"2026-01-01T00:00:00Z"}`, key, key)

	prod, err := kgo.NewClient(kgo.SeedBrokers(brokers))
	if err != nil {
		t.Fatal(err)
	}
	defer prod.Close()
	err = prod.ProduceSync(ctx, &kgo.Record{
		Topic: dlqTopic, Key: []byte(key), Value: []byte(value),
		Headers: []kgo.RecordHeader{{Key: "reason", Value: []byte("test")}},
	}).FirstErr()
	if err != nil {
		t.Fatal(err)
	}

	moved, err := Run(ctx, brokers)
	if err != nil {
		t.Fatal(err)
	}
	if moved < 1 {
		t.Fatalf("first run moved %d, want at least 1", moved)
	}
	if n := copiesOnMainTopic(ctx, t, key, value); n != 1 {
		t.Fatalf("after first run: %d copies on page-changes, want exactly 1 (same key and value)", n)
	}

	// A second run must not replay the same record again. Other messages may
	// legitimately move (e.g. an invalid one that keeps coming back), so check
	// this record, not the total.
	if _, err := Run(ctx, brokers); err != nil {
		t.Fatal(err)
	}
	if n := copiesOnMainTopic(ctx, t, key, value); n != 1 {
		t.Fatalf("after second run: %d copies on page-changes, want still 1", n)
	}
}
