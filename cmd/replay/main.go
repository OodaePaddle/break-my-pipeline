// Command replay moves dead-lettered messages back onto the main topic.
//
// Run it after fixing whatever made the messages fail. It reads the
// dead-letter topic as consumer group "replay", republishes each message
// (same key, same value) to page-changes, and commits only after Kafka has
// acknowledged the republish. Running it again moves nothing new.
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	mainTopic = "page-changes"
	dlqTopic  = "page-changes.dlq"
	group     = "replay"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	brokers := os.Getenv("KAFKA_BROKERS")
	if brokers == "" {
		brokers = "localhost:9092"
	}
	moved, err := Run(ctx, brokers)
	if err != nil {
		log.Fatalf("replay: %v", err)
	}
	fmt.Printf("replayed %d messages from %s to %s\n", moved, dlqTopic, mainTopic)
}

// Run republishes every dead-letter message that was there when it started
// and that the group has not already replayed. It stops at the end offsets
// read at startup, so a message that fails again and is dead-lettered anew
// cannot make it loop forever. It returns how many messages it moved.
func Run(ctx context.Context, brokers string) (int, error) {
	seeds := strings.Split(brokers, ",")

	adm, err := kgo.NewClient(kgo.SeedBrokers(seeds...))
	if err != nil {
		return 0, err
	}
	defer adm.Close()
	ka := kadm.NewClient(adm)

	ends, err := ka.ListEndOffsets(ctx, dlqTopic)
	if err != nil {
		return 0, err
	}
	starts, err := ka.ListStartOffsets(ctx, dlqTopic)
	if err != nil {
		return 0, err
	}
	committed, err := ka.FetchOffsets(ctx, group)
	if err != nil {
		return 0, err
	}

	// For each partition: replay from "next" up to (not including) "end".
	end := map[int32]int64{}
	pending := map[int32]bool{}
	ends.Each(func(lo kadm.ListedOffset) {
		if lo.Err != nil {
			return
		}
		next := int64(0)
		if s, ok := starts.Lookup(dlqTopic, lo.Partition); ok && s.Err == nil {
			next = s.Offset
		}
		if c, ok := committed.Lookup(dlqTopic, lo.Partition); ok && c.Err == nil && c.At > next {
			next = c.At
		}
		end[lo.Partition] = lo.Offset
		if next < lo.Offset {
			pending[lo.Partition] = true
		}
	})
	if len(pending) == 0 {
		return 0, nil
	}

	cl, err := kgo.NewClient(
		kgo.SeedBrokers(seeds...),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(dlqTopic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
	)
	if err != nil {
		return 0, err
	}
	defer cl.Close()

	moved := 0
	for len(pending) > 0 {
		fetches := cl.PollRecords(ctx, 100)
		if ctx.Err() != nil {
			return moved, ctx.Err()
		}
		if errs := fetches.Errors(); len(errs) > 0 {
			return moved, errs[0].Err
		}
		var batch []*kgo.Record
		for _, r := range fetches.Records() {
			if r.Offset < end[r.Partition] { // ignore anything that arrived after we started
				batch = append(batch, r)
			}
		}
		if len(batch) == 0 {
			continue
		}
		out := make([]*kgo.Record, len(batch))
		for i, r := range batch {
			out[i] = &kgo.Record{Topic: mainTopic, Key: r.Key, Value: r.Value}
		}
		// Wait for Kafka to confirm the republish BEFORE committing the offsets,
		// the same rule as in the indexer.
		if err := cl.ProduceSync(ctx, out...).FirstErr(); err != nil {
			return moved, err
		}
		if err := cl.CommitRecords(ctx, batch...); err != nil {
			return moved, err
		}
		moved += len(batch)
		for _, r := range batch {
			if r.Offset+1 >= end[r.Partition] {
				delete(pending, r.Partition)
			}
		}
	}
	return moved, nil
}
