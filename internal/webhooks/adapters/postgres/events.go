package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/kumi-blocks/libs/kumi-core/go/errs"
	"github.com/kumi-blocks/libs/kumi-core/go/ids"

	"github.com/kumi-blocks/nagare/internal/webhooks/domain"
)

const (
	eventColumns = `e.id, e.seq, e.type, e.source, e.subject, e.time, e.data, e.traceparent, e.received_at`

	// lockEventCounter creates the tenant's counter on its first event and holds its row until the commit, so seq
	// follows the commit order (ADR 18).
	lockEventCounter = `INSERT INTO event_counters (tenant_id, last_seq) VALUES (current_setting('kumi.tenant_id')::uuid, 0)
ON CONFLICT (tenant_id) DO UPDATE SET last_seq = event_counters.last_seq
RETURNING last_seq`

	insertEvent = `INSERT INTO events (id, tenant_id, seq, type, source, subject, time, data, traceparent, received_at)
VALUES ($1, current_setting('kumi.tenant_id')::uuid, $2, $3, $4, $5, $6, $7, $8, $9)
ON CONFLICT (id, tenant_id) DO NOTHING`

	advanceEventCounter = `UPDATE event_counters SET last_seq = $1`

	readStreamBounds = `SELECT coalesce((SELECT min(seq) FROM events WHERE received_at >= $1), 0),
       coalesce((SELECT last_seq FROM event_counters), 0)`

	matchTypes = `(cardinality($%[1]d::text[]) + cardinality($%[2]d::text[]) = 0 OR e.type = ANY($%[1]d)
     OR EXISTS (SELECT 1 FROM unnest($%[2]d::text[]) AS p(prefix) WHERE starts_with(e.type, p.prefix)))`

	readStream = `SELECT ` + eventColumns + ` FROM events e
WHERE e.seq > $1 AND e.seq >= $2 AND %s
ORDER BY e.seq
LIMIT $5`

	selectRecoverable = `SELECT ` + eventColumns + ` FROM events e
WHERE e.time >= $1 AND e.time < $2 AND e.received_at >= $3 AND %s
ORDER BY e.time, e.id
LIMIT $6`

	upsertRecovered = `INSERT INTO deliveries AS d
    (id, tenant_id, subscription_id, event_id, event_type, event_time, status, next_attempt_at, expires_at, created_at)
SELECT r.id, current_setting('kumi.tenant_id')::uuid, $1, r.event_id, r.event_type, r.event_time, 'pending', $2, $3, $2
FROM unnest($4::uuid[], $5::uuid[], $6::text[], $7::timestamptz[]) AS r(id, event_id, event_type, event_time)
ON CONFLICT (subscription_id, event_id, tenant_id) DO UPDATE
SET status = 'pending', attempts = 0, next_attempt_at = EXCLUDED.next_attempt_at, expires_at = EXCLUDED.expires_at, lease_until = NULL
WHERE d.status <> 'pending'`

	// upsertRedelivered also moves a pending delivery that no worker holds to now, keeping its attempts while it
	// has not expired.
	upsertRedelivered = `INSERT INTO deliveries AS d
    (id, tenant_id, subscription_id, event_id, event_type, event_time, status, next_attempt_at, expires_at, created_at)
VALUES ($1, current_setting('kumi.tenant_id')::uuid, $2, $3, $4, $5, 'pending', $6, $7, $6)
ON CONFLICT (subscription_id, event_id, tenant_id) DO UPDATE
SET status = 'pending',
    attempts = CASE WHEN d.status = 'pending' AND d.expires_at > EXCLUDED.next_attempt_at THEN d.attempts ELSE 0 END,
    expires_at = CASE WHEN d.status = 'pending' AND d.expires_at > EXCLUDED.next_attempt_at THEN d.expires_at ELSE EXCLUDED.expires_at END,
    next_attempt_at = EXCLUDED.next_attempt_at,
    lease_until = NULL
WHERE d.lease_until IS NULL OR d.lease_until <= EXCLUDED.next_attempt_at
RETURNING ` + deliveryColumns
)

// InsertEvent keeps the event once per id and gives it the tenant's next seq; a repeated event takes no number,
// so seq has no gaps.
func (s *Store) InsertEvent(ctx context.Context, e domain.Event) (bool, error) {
	var inserted bool
	err := s.runOperation(ctx, "insert_event", func(ctx context.Context, tx pgx.Tx) error {
		var last int64
		if err := tx.QueryRow(ctx, lockEventCounter).Scan(&last); err != nil {
			return fmt.Errorf("postgres: lock event counter: %w", err)
		}
		tag, err := tx.Exec(ctx, insertEvent, e.ID, last+1, e.Type, e.Source, e.Subject, e.Time, e.Data, e.TraceParent, e.ReceivedAt)
		if err != nil {
			return fmt.Errorf("postgres: insert event: %w", err)
		}
		if inserted = tag.RowsAffected() == 1; !inserted {
			return nil
		}
		if _, err = tx.Exec(ctx, advanceEventCounter, last+1); err != nil {
			return fmt.Errorf("postgres: advance event counter: %w", err)
		}
		return nil
	})
	return inserted, err
}

func (s *Store) ReadEventStream(ctx context.Context, q domain.StreamQuery) (domain.StreamPage, error) {
	var out domain.StreamPage
	err := s.runReadOperation(ctx, "read_event_stream", func(ctx context.Context, tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, readStreamBounds, q.Cutoff).Scan(&out.Bounds.OldestSeq, &out.Bounds.LastSeq); err != nil {
			return fmt.Errorf("postgres: read stream bounds: %w", err)
		}
		if out.Bounds.OldestSeq == 0 {
			return nil
		}
		exact, prefixes := q.Types.SplitForQuery()
		rows, err := tx.Query(ctx, fmt.Sprintf(readStream, fmt.Sprintf(matchTypes, 3, 4)), q.AfterSeq, out.Bounds.OldestSeq, exact, prefixes, q.Limit)
		if err != nil {
			return fmt.Errorf("postgres: read event stream: %w", err)
		}
		out.Events, err = pgx.CollectRows(rows, scanEvent)
		return err
	})
	return out, err
}

func (s *Store) GetEvent(ctx context.Context, id ids.UUID, cutoff time.Time) (domain.Event, error) {
	var event domain.Event
	err := s.runReadOperation(ctx, "get_event", func(ctx context.Context, tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `SELECT `+eventColumns+` FROM events e WHERE e.id = $1 AND e.received_at >= $2`, id, cutoff)
		if err != nil {
			return fmt.Errorf("postgres: read event: %w", err)
		}
		event, err = pgx.CollectExactlyOneRow(rows, scanEvent)
		if errors.Is(err, pgx.ErrNoRows) {
			return newEventNotFound(id)
		}
		return err
	})
	return event, err
}

func (s *Store) ListRecoverableEvents(ctx context.Context, q domain.RecoverQuery) ([]domain.Event, error) {
	var events []domain.Event
	err := s.runOperation(ctx, "list_recoverable_events", func(ctx context.Context, tx pgx.Tx) error {
		since := q.Since
		if since.Before(q.Subscription.CreatedAt) {
			since = q.Subscription.CreatedAt
		}
		exact, prefixes := q.Subscription.EventTypes.SplitForQuery()
		rows, err := tx.Query(ctx, fmt.Sprintf(selectRecoverable, fmt.Sprintf(matchTypes, 4, 5)), since, q.Until, q.Cutoff, exact, prefixes, q.Limit)
		if err != nil {
			return fmt.Errorf("postgres: list recoverable events: %w", err)
		}
		events, err = pgx.CollectRows(rows, scanEvent)
		return err
	})
	return events, err
}

func (s *Store) RequeueEventDeliveries(ctx context.Context, deliveries []domain.Delivery) (int, error) {
	if len(deliveries) == 0 {
		return 0, nil
	}
	var requeued int
	err := s.runOperation(ctx, "requeue_event_deliveries", func(ctx context.Context, tx pgx.Tx) error {
		first := deliveries[0]
		deliveryIDs, eventIDs := make([]ids.UUID, len(deliveries)), make([]ids.UUID, len(deliveries))
		types, times := make([]string, len(deliveries)), make([]time.Time, len(deliveries))
		for i, d := range deliveries {
			deliveryIDs[i], eventIDs[i], types[i], times[i] = d.ID, d.EventID, d.EventType, d.EventTime
		}
		tag, err := tx.Exec(ctx, upsertRecovered, first.SubscriptionID, first.CreatedAt, first.ExpiresAt, deliveryIDs, eventIDs, types, times)
		if err != nil {
			return fmt.Errorf("postgres: requeue event deliveries: %w", err)
		}
		requeued = int(tag.RowsAffected())
		return nil
	})
	return requeued, err
}

func (s *Store) RedeliverEvent(ctx context.Context, d domain.Delivery, now time.Time) (domain.Delivery, error) {
	var delivery domain.Delivery
	err := s.runOperation(ctx, "redeliver_event", func(ctx context.Context, tx pgx.Tx) error {
		found, err := scanDelivery(tx.QueryRow(ctx, upsertRedelivered, d.ID, d.SubscriptionID, d.EventID, d.EventType, d.EventTime, now, d.ExpiresAt))
		if errors.Is(err, pgx.ErrNoRows) {
			return errs.Newf(domain.ErrDeliveryNotRetryable, "the delivery of event %s is being sent now", d.EventID)
		}
		if err != nil {
			return fmt.Errorf("postgres: redeliver event: %w", err)
		}
		delivery = found
		return nil
	})
	return delivery, err
}

func (s *Store) CloseCircuit(ctx context.Context, subscriptionID ids.UUID) error {
	return s.runOperation(ctx, "close_circuit", func(ctx context.Context, tx pgx.Tx) error {
		_, err := tx.Exec(ctx, closeCircuit, subscriptionID)
		return err
	})
}

func scanEvent(row pgx.CollectableRow) (domain.Event, error) {
	var e domain.Event
	err := row.Scan(&e.ID, &e.Seq, &e.Type, &e.Source, &e.Subject, &e.Time, &e.Data, &e.TraceParent, &e.ReceivedAt)
	return e, err
}

func newEventNotFound(id ids.UUID) error {
	return errs.Newf(errs.NotFound, "event %s does not exist", id)
}
