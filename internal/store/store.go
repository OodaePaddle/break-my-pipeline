// Package store writes changes to Postgres using the outbox pattern.
package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"break-my-pipeline/internal/event"
)

type Store struct {
	pool *pgxpool.Pool
}

func New(ctx context.Context, dsn string) (*Store, error) {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, err
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	return &Store{pool: pool}, nil
}

func (s *Store) Close() { s.pool.Close() }

// Save records one change. In ONE transaction it: takes the next outbox id
// (used as the change's version), inserts the outbox row, updates the page,
// and saves the stream position. All of it commits or none of it does.
// If the event id was already saved, nothing is added and inserted is false.
func (s *Store) Save(ctx context.Context, c event.Change, lastEventID string) (inserted bool, err error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx) // no-op after a successful Commit

	if err := tx.QueryRow(ctx, "SELECT nextval('outbox_id_seq')").Scan(&c.Version); err != nil {
		return false, fmt.Errorf("next outbox id: %w", err)
	}
	payload, err := json.Marshal(c)
	if err != nil {
		return false, err
	}
	tag, err := tx.Exec(ctx, `
		INSERT INTO outbox (id, event_id, aggregateid, payload)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT (event_id) DO NOTHING`,
		c.Version, c.EventID, c.PageKey, payload)
	if err != nil {
		return false, fmt.Errorf("insert outbox: %w", err)
	}
	inserted = tag.RowsAffected() == 1

	if inserted {
		_, err = tx.Exec(ctx, `
			INSERT INTO pages (page_key, wiki, title, editor, comment, version, updated_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7)
			ON CONFLICT (page_key) DO UPDATE SET
				editor = EXCLUDED.editor, comment = EXCLUDED.comment,
				version = EXCLUDED.version, updated_at = EXCLUDED.updated_at
			WHERE pages.version < EXCLUDED.version`,
			c.PageKey, c.Wiki, c.Title, c.Editor, c.Comment, c.Version, c.At)
		if err != nil {
			return false, fmt.Errorf("upsert page: %w", err)
		}
	}

	if lastEventID != "" {
		_, err = tx.Exec(ctx, `
			INSERT INTO stream_position (id, last_event_id) VALUES (1, $1)
			ON CONFLICT (id) DO UPDATE SET last_event_id = EXCLUDED.last_event_id`, lastEventID)
		if err != nil {
			return false, fmt.Errorf("save position: %w", err)
		}
	}
	return inserted, tx.Commit(ctx)
}

// LastEventID returns the saved stream position, or "" if none yet.
func (s *Store) LastEventID(ctx context.Context) (string, error) {
	var id string
	err := s.pool.QueryRow(ctx, "SELECT last_event_id FROM stream_position WHERE id = 1").Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	return id, err
}

// AllChanges returns every saved change (from the outbox payloads), oldest first.
func (s *Store) AllChanges(ctx context.Context) ([]event.Change, error) {
	rows, err := s.pool.Query(ctx, "SELECT payload FROM outbox ORDER BY id")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []event.Change
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		var c event.Change
		if err := json.Unmarshal(raw, &c); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}
