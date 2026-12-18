// Command ingester reads live Wikipedia edits (or generated ones) into Postgres.
//
// Data: Wikimedia EventStreams, https://stream.wikimedia.org (CC0 data).
package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"os"
	"os/signal"
	"time"

	"break-my-pipeline/internal/event"
	"break-my-pipeline/internal/store"
	"break-my-pipeline/internal/stream"
)

const wikiURL = "https://stream.wikimedia.org/v2/stream/recentchange"

func main() {
	generate := flag.Int("generate", 0, "save N generated events and exit (default: live stream)")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		dsn = "postgres://postgres:postgres@localhost:5432/bmp"
	}
	st, err := store.New(ctx, dsn)
	if err != nil {
		log.Fatalf("postgres: %v", err)
	}
	defer st.Close()

	if *generate > 0 {
		saved := 0
		for _, c := range event.Generate(*generate) {
			ok, err := st.Save(ctx, c, "")
			if err != nil {
				log.Fatalf("save: %v", err)
			}
			if ok {
				saved++
			}
		}
		log.Printf("generated %d events, %d new", *generate, saved)
		return
	}
	live(ctx, st)
}

// live reads the stream forever, reconnecting with backoff from the saved position.
func live(ctx context.Context, st *store.Store) {
	backoff := time.Second
	saved := 0
	for ctx.Err() == nil {
		last, err := st.LastEventID(ctx)
		if err != nil {
			log.Fatalf("read position: %v", err)
		}
		err = stream.Read(ctx, wikiURL, last, func(id string, data []byte) error {
			c, perr := event.ParseWiki(data)
			if errors.Is(perr, event.ErrSkip) {
				return nil
			}
			if perr != nil {
				log.Printf("bad event, skipping: %v", perr)
				return nil
			}
			if _, serr := st.Save(ctx, c, id); serr != nil {
				return serr
			}
			backoff = time.Second // healthy again
			if saved++; saved%100 == 0 {
				log.Printf("saved %d events", saved)
			}
			return nil
		})
		if ctx.Err() != nil {
			return
		}
		log.Printf("stream ended (%v); reconnecting in %s", err, backoff)
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		if backoff *= 2; backoff > 30*time.Second {
			backoff = 30 * time.Second
		}
	}
}
