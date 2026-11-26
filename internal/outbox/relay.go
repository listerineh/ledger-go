// Package outbox publishes events written by the ledger in the same database
// transaction as the money movement (transactional outbox pattern).
//
// Delivery is at-least-once: if the process dies after Publish but before the
// UPDATE commits, the event is published again. Consumers dedupe on Event.ID.
package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/sync/errgroup"
)

type Event struct {
	ID          int64           `json:"id"`
	AggregateID string          `json:"aggregate_id"`
	Type        string          `json:"type"`
	Payload     json.RawMessage `json:"payload"`
	CreatedAt   time.Time       `json:"created_at"`
}

type Publisher interface {
	Publish(ctx context.Context, events []Event) error
}

// LogPublisher writes events as structured logs. It stands in for a broker
// (SNS, Kafka, Pub/Sub) so the relay can be exercised end to end.
type LogPublisher struct{ Logger *slog.Logger }

func (p LogPublisher) Publish(_ context.Context, events []Event) error {
	for _, e := range events {
		p.Logger.Info("event published", "event_id", e.ID, "type", e.Type, "aggregate_id", e.AggregateID)
	}
	return nil
}

type Relay struct {
	pool      *pgxpool.Pool
	publisher Publisher
	batchSize int
	interval  time.Duration
	logger    *slog.Logger
}

func NewRelay(pool *pgxpool.Pool, publisher Publisher, batchSize int, interval time.Duration, logger *slog.Logger) *Relay {
	if logger == nil {
		logger = slog.Default()
	}
	return &Relay{pool: pool, publisher: publisher, batchSize: batchSize, interval: interval, logger: logger}
}

// Run starts `workers` pollers that claim disjoint batches with SKIP LOCKED.
// It returns when ctx is cancelled or a worker fails.
func (r *Relay) Run(ctx context.Context, workers int) error {
	g, ctx := errgroup.WithContext(ctx)
	for i := range workers {
		g.Go(func() error {
			ticker := time.NewTicker(r.interval)
			defer ticker.Stop()
			for {
				n, err := r.PublishBatch(ctx)
				if err != nil {
					if errors.Is(err, context.Canceled) {
						return nil
					}
					r.logger.Error("outbox batch failed", "worker", i, "err", err)
				}
				if n == r.batchSize {
					continue // backlog: drain without waiting
				}
				select {
				case <-ctx.Done():
					return nil
				case <-ticker.C:
				}
			}
		})
	}
	if err := g.Wait(); err != nil {
		return fmt.Errorf("outbox relay: %w", err)
	}
	return nil
}

// PublishBatch claims up to batchSize unpublished events, publishes them and
// marks them published, all inside one transaction holding the row locks.
func (r *Relay) PublishBatch(ctx context.Context) (int, error) {
	var count int
	err := pgx.BeginFunc(ctx, r.pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
			SELECT id, aggregate_id::text, event_type, payload, created_at
			FROM outbox WHERE published_at IS NULL
			ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED`, r.batchSize)
		if err != nil {
			return fmt.Errorf("claim events: %w", err)
		}
		events, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (Event, error) {
			var e Event
			err := row.Scan(&e.ID, &e.AggregateID, &e.Type, &e.Payload, &e.CreatedAt)
			return e, err
		})
		if err != nil {
			return fmt.Errorf("scan events: %w", err)
		}
		if len(events) == 0 {
			return nil
		}
		if err := r.publisher.Publish(ctx, events); err != nil {
			return fmt.Errorf("publish %d events: %w", len(events), err)
		}
		ids := make([]int64, len(events))
		for i, e := range events {
			ids[i] = e.ID
		}
		if _, err := tx.Exec(ctx, `UPDATE outbox SET published_at = now() WHERE id = ANY($1)`, ids); err != nil {
			return fmt.Errorf("mark published: %w", err)
		}
		count = len(events)
		return nil
	})
	if err != nil {
		return 0, err
	}
	return count, nil
}
