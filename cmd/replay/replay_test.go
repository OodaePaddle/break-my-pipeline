//go:build integration

package main

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

const brokers = "localhost:9092"

func TestReplay(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	// A unique record, so earlier runs of this test cannot interfere.
	key := fmt.Sprintf("test:replay-%d", time.Now().UnixNano())
	value := fmt.Sprintf(`{"event_id":"%s","page_key":"%s"}`, key, key)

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

	// The record must now be on page-changes with the same key and value.
	cons, err := kgo.NewClient(kgo.SeedBrokers(brokers), kgo.ConsumeTopics(mainTopic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer cons.Close()
	found := false
	for !found && ctx.Err() == nil {
		pctx, pcancel := context.WithTimeout(ctx, 5*time.Second)
		fetches := cons.PollFetches(pctx)
		pcancel()
		fetches.EachRecord(func(r *kgo.Record) {
			if string(r.Key) == key && string(r.Value) == value {
				found = true
			}
		})
		if pctx.Err() != nil && len(fetches.Records()) == 0 {
			break // nothing more to read
		}
	}
	if !found {
		t.Fatal("record never reached page-changes with the same key and value")
	}

	moved, err = Run(ctx, brokers)
	if err != nil {
		t.Fatal(err)
	}
	if moved != 0 {
		t.Fatalf("second run moved %d, want 0", moved)
	}
}
