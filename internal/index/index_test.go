package index

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"break-my-pipeline/internal/event"
	"break-my-pipeline/internal/search"
)

func init() { backoffStart, backoffMax = time.Millisecond, 5 * time.Millisecond }

type fakeSink struct {
	written    []string // event ids
	failFirst  int      // whole-request failures before recovering
	alwaysFail bool
	permanent  map[string]bool
	calls      int
}

func (f *fakeSink) Write(ctx context.Context, cs []event.Change) ([]error, error) {
	f.calls++
	if f.alwaysFail {
		return nil, errors.New("opensearch down")
	}
	if f.failFirst > 0 {
		f.failFirst--
		return nil, errors.New("opensearch down")
	}
	errs := make([]error, len(cs))
	for i, c := range cs {
		if f.permanent[c.EventID] {
			errs[i] = fmt.Errorf("%w: mapper_parsing_exception", search.ErrPermanent)
			continue
		}
		f.written = append(f.written, c.EventID)
	}
	return errs, nil
}

type dlqEntry struct {
	r      Record
	reason string
}
type fakeDLQ struct {
	got  []dlqEntry
	fail bool
}

func (d *fakeDLQ) Send(ctx context.Context, r Record, reason string) error {
	if d.fail {
		return errors.New("kafka down")
	}
	d.got = append(d.got, dlqEntry{r, reason})
	return nil
}

func rec(id string) Record {
	b, _ := json.Marshal(event.Change{EventID: id, PageKey: "w:" + id, Version: 1})
	return Record{Key: []byte("w:" + id), Value: b}
}

func TestAllWritten(t *testing.T) {
	s, d := &fakeSink{}, &fakeDLQ{}
	if err := Process(context.Background(), s, d, []Record{rec("a"), rec("b")}); err != nil {
		t.Fatal(err)
	}
	if len(s.written) != 2 || len(d.got) != 0 {
		t.Fatalf("written=%v dlq=%d", s.written, len(d.got))
	}
}

func TestBadJSONDeadLettered(t *testing.T) {
	s, d := &fakeSink{}, &fakeDLQ{}
	bad := Record{Key: []byte("k"), Value: []byte("{not json")}
	if err := Process(context.Background(), s, d, []Record{rec("a"), bad, rec("b")}); err != nil {
		t.Fatal(err)
	}
	if len(s.written) != 2 {
		t.Fatalf("written=%v", s.written)
	}
	if len(d.got) != 1 || string(d.got[0].r.Value) != "{not json" || d.got[0].reason == "" {
		t.Fatalf("dlq=%+v", d.got)
	}
}

func TestPermanentDeadLettered(t *testing.T) {
	s, d := &fakeSink{permanent: map[string]bool{"b": true}}, &fakeDLQ{}
	if err := Process(context.Background(), s, d, []Record{rec("a"), rec("b")}); err != nil {
		t.Fatal(err)
	}
	if len(s.written) != 1 || s.written[0] != "a" {
		t.Fatalf("written=%v", s.written)
	}
	if len(d.got) != 1 || string(d.got[0].r.Key) != "w:b" || d.got[0].reason == "" {
		t.Fatalf("dlq=%+v", d.got)
	}
}

func TestTransientRetried(t *testing.T) {
	s, d := &fakeSink{failFirst: 2}, &fakeDLQ{}
	if err := Process(context.Background(), s, d, []Record{rec("a"), rec("b")}); err != nil {
		t.Fatal(err)
	}
	if len(s.written) != 2 || len(d.got) != 0 || s.calls != 3 {
		t.Fatalf("written=%v dlq=%d calls=%d", s.written, len(d.got), s.calls)
	}
}

func TestCancelledWhileDown(t *testing.T) {
	s, d := &fakeSink{alwaysFail: true}, &fakeDLQ{}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := Process(ctx, s, d, []Record{rec("a")}); err == nil {
		t.Fatal("want an error when cancelled while the sink is down")
	}
	if len(d.got) != 0 {
		t.Fatal("nothing may be dead-lettered while the sink is merely down")
	}
}

func TestDLQFailure(t *testing.T) {
	s, d := &fakeSink{}, &fakeDLQ{fail: true}
	bad := Record{Key: []byte("k"), Value: []byte("{not json")}
	if err := Process(context.Background(), s, d, []Record{bad}); err == nil {
		t.Fatal("want an error when the dead-letter send fails")
	}
}
