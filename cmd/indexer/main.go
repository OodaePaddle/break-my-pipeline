// Command indexer reads changes from Kafka and writes them to OpenSearch.
//
// The rule that makes the pipeline safe: a Kafka offset is committed only
// AFTER OpenSearch confirmed the write. A crash in between means the batch is
// delivered again, and writing it again is harmless (see internal/search).
package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"break-my-pipeline/internal/index"
	"break-my-pipeline/internal/search"
)

const (
	topic    = "page-changes"
	dlqTopic = "page-changes.dlq"
	group    = "indexer"
)

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// kafkaDLQ sends a failed message to the dead-letter topic unchanged
// (same key and value), with the reason in a header.
type kafkaDLQ struct{ cl *kgo.Client }

func (d kafkaDLQ) Send(ctx context.Context, r index.Record, reason string) error {
	rec := &kgo.Record{
		Topic:   dlqTopic,
		Key:     r.Key,
		Value:   r.Value,
		Headers: []kgo.RecordHeader{{Key: "reason", Value: []byte(reason)}},
	}
	return d.cl.ProduceSync(ctx, rec).FirstErr()
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	delay, _ := time.ParseDuration(env("INDEX_DELAY", "0")) // slows each write, so a kill lands mid-stream
	commitFirst := os.Getenv("COMMIT_BEFORE_WRITE") == "1"  // deliberately WRONG order, for the sanity check
	if commitFirst {
		log.Print("WARNING: COMMIT_BEFORE_WRITE=1, committing offsets before writing")
	}

	sc := search.New(env("OPENSEARCH_URL", "http://localhost:9200"))
	for {
		err := sc.EnsureIndexes(ctx)
		if err == nil {
			break
		}
		log.Printf("waiting for opensearch: %v", err)
		select {
		case <-ctx.Done():
			return
		case <-time.After(2 * time.Second):
		}
	}

	cl, err := kgo.NewClient(
		kgo.SeedBrokers(strings.Split(env("KAFKA_BROKERS", "localhost:9092"), ",")...),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
		kgo.SessionTimeout(10*time.Second),
	)
	if err != nil {
		log.Fatalf("kafka: %v", err)
	}
	defer cl.Close()
	dlq := kafkaDLQ{cl}

	total := 0
	for ctx.Err() == nil {
		fetches := cl.PollRecords(ctx, 100)
		if ctx.Err() != nil {
			return
		}
		if errs := fetches.Errors(); len(errs) > 0 {
			log.Fatalf("poll: %v", errs[0].Err)
		}
		recs := fetches.Records()
		if len(recs) == 0 {
			continue
		}
		batch := make([]index.Record, len(recs))
		for i, r := range recs {
			batch[i] = index.Record{Key: r.Key, Value: r.Value}
		}

		if commitFirst {
			if err := cl.CommitRecords(ctx, recs...); err != nil {
				log.Fatalf("commit: %v", err)
			}
		}
		time.Sleep(delay)
		if err := index.Process(ctx, sc, dlq, batch); err != nil {
			log.Fatalf("process: %v", err) // exit WITHOUT committing; the batch will be redelivered
		}
		if !commitFirst {
			// Second pause: written but not yet committed. A kill here must
			// cause redelivery (not loss), which the kill test then observes.
			time.Sleep(delay)
			if err := cl.CommitRecords(ctx, recs...); err != nil {
				log.Fatalf("commit: %v", err)
			}
		}
		total += len(recs)
		log.Printf("indexed %d records (total %d)", len(recs), total)
	}
}
