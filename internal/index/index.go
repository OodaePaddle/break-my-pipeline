// Package index decides what happens to each Kafka message on its way to OpenSearch.
package index

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"break-my-pipeline/internal/event"
	"break-my-pipeline/internal/search"
)

// Record is one Kafka message.
type Record struct{ Key, Value []byte }

// Sink writes changes to the search index (implemented by search.Client).
type Sink interface {
	Write(context.Context, []event.Change) ([]error, error)
}

// DeadLetter parks a message that can never succeed (implemented over Kafka).
type DeadLetter interface {
	Send(ctx context.Context, r Record, reason string) error
}

// Retry delays: start small, double each time, never above the max.
var backoffStart, backoffMax = time.Second, 30 * time.Second

// Process returns nil only when EVERY record in the batch is either written
// to the sink or sent to the dead-letter topic. Only then may the caller
// commit the Kafka offsets. Anything that might still succeed (the sink being
// down, a 429) is retried with backoff, never dead-lettered. If ctx ends
// first, or the dead-letter send fails, an error is returned and the caller
// must not commit.
func Process(ctx context.Context, sink Sink, dlq DeadLetter, batch []Record) error {
	type item struct {
		rec    Record
		change event.Change
	}
	var pending []item
	for _, r := range batch {
		var c event.Change
		if err := json.Unmarshal(r.Value, &c); err != nil {
			if derr := dlq.Send(ctx, r, "invalid JSON: "+err.Error()); derr != nil {
				return fmt.Errorf("dead-letter: %w", derr)
			}
			continue
		}
		if c.EventID == "" || c.PageKey == "" {
			if derr := dlq.Send(ctx, r, "missing event_id or page_key"); derr != nil {
				return fmt.Errorf("dead-letter: %w", derr)
			}
			continue
		}
		pending = append(pending, item{r, c})
	}

	delay := backoffStart
	for len(pending) > 0 {
		changes := make([]event.Change, len(pending))
		for i, p := range pending {
			changes[i] = p.change
		}
		itemErrs, err := sink.Write(ctx, changes)

		var retry []item
		if err != nil {
			retry = pending // the whole request failed: try them all again
		} else {
			for i, p := range pending {
				switch {
				case itemErrs[i] == nil:
					// written
				case errors.Is(itemErrs[i], search.ErrPermanent):
					if derr := dlq.Send(ctx, p.rec, itemErrs[i].Error()); derr != nil {
						return fmt.Errorf("dead-letter: %w", derr)
					}
				default:
					retry = append(retry, p) // transient: try again
				}
			}
			if len(retry) < len(pending) {
				delay = backoffStart // made progress
			}
		}
		pending = retry
		if len(pending) == 0 {
			break
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("gave up with %d records unwritten: %w", len(pending), ctx.Err())
		case <-time.After(delay):
		}
		if delay *= 2; delay > backoffMax {
			delay = backoffMax
		}
	}
	return nil
}
