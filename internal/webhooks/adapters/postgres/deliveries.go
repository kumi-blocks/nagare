package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/kumi-blocks/libs/kumi-core/go/errs"
	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-core/go/page"

	"github.com/kumi-blocks/nagare/internal/webhooks/domain"
)

const (
	purgeBatch = 5000

	deliveryColumns = `d.id, d.subscription_id, d.event_id, d.event_type, d.event_time, d.status, d.attempts, d.next_attempt_at,
d.last_attempt_at, d.last_response_status, d.last_error, d.delivered_at, d.expires_at, d.created_at`

	insertDelivery = `INSERT INTO deliveries
    (id, tenant_id, subscription_id, event_id, event_type, event_time, status, next_attempt_at, expires_at, created_at)
VALUES ($1, current_setting('kumi.tenant_id')::uuid, $2, $3, $4, $5, 'pending', $6, $7, $8)
ON CONFLICT (subscription_id, event_id, tenant_id) DO NOTHING`

	tryLockDispatch = `SELECT pg_try_advisory_xact_lock(hashtextextended('nagare.dispatch.' || current_setting('kumi.tenant_id'), 0))`

	// claimDue leases the oldest due deliveries of active subscriptions whose circuit is closed or due for a
	// probe. A subscription gets at most MaxInFlight leases at a time, and one while its endpoint keeps failing.
	claimDue = `WITH inflight AS (
    SELECT subscription_id, count(*) AS n FROM deliveries
    WHERE status = 'pending' AND lease_until > $1
    GROUP BY subscription_id
), candidates AS (
    SELECT d.id, d.subscription_id, d.next_attempt_at,
           row_number() OVER (PARTITION BY d.subscription_id ORDER BY d.next_attempt_at, d.id) AS rn,
           CASE WHEN s.consecutive_failures >= $4 THEN 1 ELSE $3 END AS cap
    FROM deliveries d
    JOIN subscriptions s ON s.id = d.subscription_id AND s.tenant_id = d.tenant_id
    WHERE d.status = 'pending' AND d.next_attempt_at <= $1 AND d.expires_at > $1
      AND (d.lease_until IS NULL OR d.lease_until <= $1)
      AND s.status = 'active' AND (s.blocked_until IS NULL OR s.blocked_until <= $1)
), picked AS (
    SELECT c.id FROM candidates c LEFT JOIN inflight i ON i.subscription_id = c.subscription_id
    WHERE c.rn <= c.cap - coalesce(i.n, 0)
    ORDER BY c.next_attempt_at, c.id
    LIMIT $2
)
UPDATE deliveries d SET lease_until = $1 + make_interval(secs => $5)
FROM picked p WHERE d.id = p.id
RETURNING d.id`

	selectClaimed = `SELECT ` + deliveryColumns + `, d.lease_until, e.source, e.subject, e.time, e.data, e.traceparent, s.url
FROM deliveries d
JOIN events e ON e.id = d.event_id AND e.tenant_id = d.tenant_id
JOIN subscriptions s ON s.id = d.subscription_id AND s.tenant_id = d.tenant_id
WHERE d.id = ANY($1)
ORDER BY d.next_attempt_at, d.id`

	selectSigningSecrets = `SELECT subscription_id, version, ciphertext, created_at, expires_at FROM subscription_secrets
WHERE subscription_id = ANY($1) AND (expires_at IS NULL OR expires_at > $2)
ORDER BY subscription_id, version DESC`

	updateAttempted = `UPDATE deliveries
SET status = $2, attempts = $3, next_attempt_at = $4, lease_until = NULL, last_attempt_at = $5,
    last_response_status = $6, last_error = $7, delivered_at = $8
WHERE id = $1 AND status = 'pending' AND lease_until = $9`

	insertAttempt = `INSERT INTO delivery_attempts (delivery_id, tenant_id, number, attempted_at, response_status, duration_ms, error)
SELECT $1, current_setting('kumi.tenant_id')::uuid, coalesce(max(number), 0) + 1, $2, $3, $4, $5
FROM delivery_attempts WHERE delivery_id = $1`

	lockDeliveryState = `SELECT status, lease_until FROM deliveries WHERE id = $2 AND subscription_id = $1 FOR UPDATE`

	reviveDeadDelivery = `UPDATE deliveries d
SET status = 'pending', attempts = 0, next_attempt_at = $3, expires_at = $4, lease_until = NULL
WHERE d.id = $2 AND d.subscription_id = $1
RETURNING ` + deliveryColumns

	advancePendingDelivery = `UPDATE deliveries d SET next_attempt_at = $3
WHERE d.id = $2 AND d.subscription_id = $1
RETURNING ` + deliveryColumns

	requeueDead = `UPDATE deliveries
SET status = 'pending', attempts = 0, next_attempt_at = $5, expires_at = $6, lease_until = NULL
WHERE id IN (
    SELECT id FROM deliveries
    WHERE subscription_id = $1 AND status = 'dead' AND event_time >= $2 AND event_time < $3
    ORDER BY event_time, id
    LIMIT $4
)`

	closeCircuit = `UPDATE subscriptions SET blocked_until = NULL WHERE id = $1`

	// countFailure restarts the streak when the previous failure is older than the gap ($3 seconds).
	countFailure = `UPDATE subscriptions
SET consecutive_failures = consecutive_failures + 1,
    failing_since = CASE WHEN failing_since IS NULL OR last_failure_at IS NULL OR last_failure_at < $2::timestamptz - make_interval(secs => $3)
                         THEN $2::timestamptz ELSE failing_since END,
    last_failure_at = $2::timestamptz
WHERE id = $1
RETURNING consecutive_failures, failing_since`
)

func (s *Store) InsertDeliveries(ctx context.Context, deliveries []domain.Delivery) (int, error) {
	var created int
	err := s.runOperation(ctx, "insert_deliveries", func(ctx context.Context, tx pgx.Tx) error {
		batch := &pgx.Batch{}
		for _, d := range deliveries {
			batch.Queue(insertDelivery, d.ID, d.SubscriptionID, d.EventID, d.EventType, d.EventTime, d.NextAttemptAt, d.ExpiresAt, d.CreatedAt)
		}
		results := tx.SendBatch(ctx, batch)
		for range deliveries {
			tag, err := results.Exec()
			if err != nil {
				_ = results.Close()
				return fmt.Errorf("postgres: insert delivery: %w", err)
			}
			created += int(tag.RowsAffected())
		}
		return results.Close()
	})
	return created, err
}

func (s *Store) ClaimDueDeliveries(ctx context.Context, req domain.ClaimRequest) ([]domain.DueDelivery, error) {
	var due []domain.DueDelivery
	err := s.runOperation(ctx, "claim_due_deliveries", func(ctx context.Context, tx pgx.Tx) error {
		var locked bool
		if err := tx.QueryRow(ctx, tryLockDispatch).Scan(&locked); err != nil {
			return fmt.Errorf("postgres: lock dispatch: %w", err)
		}
		if !locked {
			return nil
		}
		rows, err := tx.Query(ctx, claimDue, req.Now, req.Limit, req.MaxInFlight, req.CircuitThreshold, req.Lease.Seconds())
		if err != nil {
			return fmt.Errorf("postgres: claim deliveries: %w", err)
		}
		claimed, err := pgx.CollectRows(rows, pgx.RowTo[ids.UUID])
		if err != nil || len(claimed) == 0 {
			return err
		}
		if due, err = loadClaimed(ctx, tx, claimed); err != nil {
			return err
		}
		return attachSecrets(ctx, tx, due, req.Now)
	})
	return due, err
}

func loadClaimed(ctx context.Context, tx pgx.Tx, claimed []ids.UUID) ([]domain.DueDelivery, error) {
	rows, err := tx.Query(ctx, selectClaimed, claimed)
	if err != nil {
		return nil, fmt.Errorf("postgres: load claimed deliveries: %w", err)
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (domain.DueDelivery, error) {
		var (
			due  domain.DueDelivery
			cols deliveryRow
		)
		e := &due.Event
		err := row.Scan(append(cols.listScanTargets(), &due.LeasedUntil, &e.Source, &e.Subject, &e.Time, &e.Data, &e.TraceParent, &due.URL)...)
		due.Delivery = cols.toDelivery()
		e.ID, e.Type = due.Delivery.EventID, due.Delivery.EventType
		return due, err
	})
}

func attachSecrets(ctx context.Context, tx pgx.Tx, due []domain.DueDelivery, now time.Time) error {
	subscriptions := make([]ids.UUID, 0, len(due))
	for _, d := range due {
		subscriptions = append(subscriptions, d.Delivery.SubscriptionID)
	}
	rows, err := tx.Query(ctx, selectSigningSecrets, subscriptions, now)
	if err != nil {
		return fmt.Errorf("postgres: load signing secrets: %w", err)
	}
	defer rows.Close()
	bySubscription := map[ids.UUID][]domain.EncryptedSecret{}
	for rows.Next() {
		var (
			subscriptionID ids.UUID
			secret         domain.EncryptedSecret
		)
		if err := rows.Scan(&subscriptionID, &secret.Version, &secret.Ciphertext, &secret.CreatedAt, &secret.ExpiresAt); err != nil {
			return fmt.Errorf("postgres: scan signing secret: %w", err)
		}
		bySubscription[subscriptionID] = append(bySubscription[subscriptionID], secret)
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("postgres: read signing secrets: %w", err)
	}
	for i := range due {
		due[i].Secrets = bySubscription[due[i].Delivery.SubscriptionID]
	}
	return nil
}

func (s *Store) RecordAttempt(ctx context.Context, result domain.AttemptResult) (bool, error) {
	var recorded bool
	err := s.runOperation(ctx, "record_attempt", func(ctx context.Context, tx pgx.Tx) error {
		a := result.Attempt
		tag, err := tx.Exec(ctx, updateAttempted, result.DeliveryID, string(result.Status), result.Attempts, result.NextAttemptAt,
			a.AttemptedAt, toNullableInt(a.ResponseStatus), toNullableText(a.Error), result.DeliveredAt, result.LeasedUntil)
		if err != nil {
			return fmt.Errorf("postgres: update delivery: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return nil
		}
		recorded = true
		if _, err := tx.Exec(ctx, insertAttempt, result.DeliveryID, a.AttemptedAt, toNullableInt(a.ResponseStatus),
			a.Duration.Milliseconds(), toNullableText(a.Error)); err != nil {
			return fmt.Errorf("postgres: insert attempt: %w", err)
		}
		return nil
	})
	return recorded, err
}

func (s *Store) MarkEndpointHealthy(ctx context.Context, subscriptionID ids.UUID) error {
	return s.runOperation(ctx, "mark_endpoint_healthy", func(ctx context.Context, tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `UPDATE subscriptions SET consecutive_failures = 0, blocked_until = NULL, failing_since = NULL, last_failure_at = NULL
			WHERE id = $1 AND (consecutive_failures <> 0 OR blocked_until IS NOT NULL OR failing_since IS NOT NULL)`, subscriptionID)
		return err
	})
}

func (s *Store) CountEndpointFailure(ctx context.Context, subscriptionID ids.UUID, now time.Time, gap time.Duration) (domain.EndpointFailure, error) {
	var failure domain.EndpointFailure
	err := s.runOperation(ctx, "count_endpoint_failure", func(ctx context.Context, tx pgx.Tx) error {
		err := tx.QueryRow(ctx, countFailure, subscriptionID, now, gap.Seconds()).Scan(&failure.ConsecutiveFailures, &failure.FailingSince)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		return err
	})
	return failure, err
}

func (s *Store) BlockEndpoint(ctx context.Context, subscriptionID ids.UUID, until time.Time) error {
	return s.runOperation(ctx, "block_endpoint", func(ctx context.Context, tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `UPDATE subscriptions SET blocked_until = $2 WHERE id = $1`, subscriptionID, until)
		return err
	})
}

func (s *Store) ExpireDeliveries(ctx context.Context, now time.Time) (int, error) {
	var expired int
	err := s.runOperation(ctx, "expire_deliveries", func(ctx context.Context, tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `UPDATE deliveries SET status = 'dead', next_attempt_at = NULL, lease_until = NULL
			WHERE status = 'pending' AND expires_at <= $1 AND (lease_until IS NULL OR lease_until <= $1)`, now)
		expired = int(tag.RowsAffected())
		return err
	})
	return expired, err
}

func (s *Store) EndPendingDeliveries(ctx context.Context, now time.Time, reason string) (int, error) {
	var ended int
	err := s.runOperation(ctx, "end_pending_deliveries", func(ctx context.Context, tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `UPDATE deliveries SET status = 'dead', next_attempt_at = NULL, lease_until = NULL, last_error = $2
			WHERE status = 'pending' AND created_at <= $1 AND (lease_until IS NULL OR lease_until <= $1)`, now, reason)
		ended = int(tag.RowsAffected())
		return err
	})
	return ended, err
}

func (s *Store) RequeueDelivery(ctx context.Context, subscriptionID, deliveryID ids.UUID, now, expiresAt time.Time) (domain.Delivery, error) {
	var delivery domain.Delivery
	err := s.runOperation(ctx, "requeue_delivery", func(ctx context.Context, tx pgx.Tx) error {
		var (
			status     string
			leaseUntil *time.Time
		)
		err := tx.QueryRow(ctx, lockDeliveryState, subscriptionID, deliveryID).Scan(&status, &leaseUntil)
		if errors.Is(err, pgx.ErrNoRows) {
			return errs.Newf(errs.NotFound, "delivery %s of subscription %s does not exist", deliveryID, subscriptionID)
		}
		if err != nil {
			return fmt.Errorf("postgres: read delivery: %w", err)
		}
		switch {
		case status == string(domain.DeliveryDelivered):
			return errs.Newf(domain.ErrDeliveryNotRetryable, "delivery %s was already delivered", deliveryID)
		case status == string(domain.DeliveryDead):
			if delivery, err = scanDelivery(tx.QueryRow(ctx, reviveDeadDelivery, subscriptionID, deliveryID, now, expiresAt)); err != nil {
				return fmt.Errorf("postgres: requeue delivery: %w", err)
			}
			_, err = tx.Exec(ctx, closeCircuit, subscriptionID)
			return err
		case leaseUntil != nil && leaseUntil.After(now):
			return errs.Newf(domain.ErrDeliveryNotRetryable, "delivery %s is being sent now", deliveryID)
		}
		if delivery, err = scanDelivery(tx.QueryRow(ctx, advancePendingDelivery, subscriptionID, deliveryID, now)); err != nil {
			return fmt.Errorf("postgres: requeue delivery: %w", err)
		}
		return nil
	})
	return delivery, err
}

func (s *Store) RequeueDeadDeliveries(ctx context.Context, req domain.ReplayRequest) (int, error) {
	var requeued int
	err := s.runOperation(ctx, "requeue_dead_deliveries", func(ctx context.Context, tx pgx.Tx) error {
		var exists bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM subscriptions WHERE id = $1)`, req.SubscriptionID).Scan(&exists); err != nil {
			return fmt.Errorf("postgres: read subscription: %w", err)
		}
		if !exists {
			return newSubscriptionNotFound(req.SubscriptionID)
		}
		tag, err := tx.Exec(ctx, requeueDead, req.SubscriptionID, req.Since, req.Until, req.Limit, req.Now, req.ExpiresAt)
		if err != nil {
			return fmt.Errorf("postgres: requeue dead deliveries: %w", err)
		}
		requeued = int(tag.RowsAffected())
		if requeued > 0 {
			_, err = tx.Exec(ctx, closeCircuit, req.SubscriptionID)
		}
		return err
	})
	return requeued, err
}

// PurgeBefore deletes finished deliveries created before cutoff, then the events no delivery points to, in
// bounded batches; the cleanup worker calls it again until it returns 0.
func (s *Store) PurgeBefore(ctx context.Context, cutoff time.Time) (int, error) {
	var purged int
	err := s.runOperation(ctx, "purge_before", func(ctx context.Context, tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `DELETE FROM deliveries WHERE id IN (
			SELECT id FROM deliveries WHERE created_at < $1 AND status <> 'pending' LIMIT $2)`, cutoff, purgeBatch)
		if err != nil {
			return fmt.Errorf("postgres: purge deliveries: %w", err)
		}
		purged = int(tag.RowsAffected())
		tag, err = tx.Exec(ctx, `DELETE FROM events WHERE id IN (
			SELECT e.id FROM events e WHERE e.received_at < $1
			AND NOT EXISTS (SELECT 1 FROM deliveries d WHERE d.event_id = e.id) LIMIT $2)`, cutoff, purgeBatch)
		if err != nil {
			return fmt.Errorf("postgres: purge events: %w", err)
		}
		purged += int(tag.RowsAffected())
		return nil
	})
	return purged, err
}

func (s *Store) GetDelivery(ctx context.Context, subscriptionID, deliveryID ids.UUID) (domain.Delivery, []domain.Attempt, error) {
	var (
		delivery domain.Delivery
		attempts []domain.Attempt
	)
	err := s.runReadOperation(ctx, "get_delivery", func(ctx context.Context, tx pgx.Tx) error {
		found, err := scanDelivery(tx.QueryRow(ctx, `SELECT `+deliveryColumns+` FROM deliveries d
			WHERE d.id = $1 AND d.subscription_id = $2`, deliveryID, subscriptionID))
		if errors.Is(err, pgx.ErrNoRows) {
			return errs.Newf(errs.NotFound, "delivery %s of subscription %s does not exist", deliveryID, subscriptionID)
		}
		if err != nil {
			return fmt.Errorf("postgres: read delivery: %w", err)
		}
		delivery = found
		rows, err := tx.Query(ctx, `SELECT number, attempted_at, response_status, duration_ms, error
			FROM delivery_attempts WHERE delivery_id = $1 ORDER BY number`, deliveryID)
		if err != nil {
			return fmt.Errorf("postgres: list attempts: %w", err)
		}
		attempts, err = pgx.CollectRows(rows, scanAttempt)
		return err
	})
	return delivery, attempts, err
}

func (s *Store) ListDeliveries(ctx context.Context, filter domain.DeliveryFilter, req page.Request) ([]domain.Delivery, error) {
	var deliveries []domain.Delivery
	err := s.runReadOperation(ctx, "list_deliveries", func(ctx context.Context, tx pgx.Tx) error {
		var exists bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM subscriptions WHERE id = $1)`, filter.SubscriptionID).Scan(&exists); err != nil {
			return fmt.Errorf("postgres: read subscription: %w", err)
		}
		if !exists {
			return newSubscriptionNotFound(filter.SubscriptionID)
		}
		rows, err := tx.Query(ctx, `SELECT `+deliveryColumns+` FROM deliveries d
			WHERE d.subscription_id = $1 AND ($2 = '' OR d.status = $2) AND ($3::uuid IS NULL OR d.id < $3)
			ORDER BY d.id DESC LIMIT $4`, filter.SubscriptionID, string(filter.Status), readAfterID(req), req.FetchLimit())
		if err != nil {
			return fmt.Errorf("postgres: list deliveries: %w", err)
		}
		deliveries, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (domain.Delivery, error) { return scanDelivery(row) })
		return err
	})
	return deliveries, err
}

type deliveryRow struct {
	d          domain.Delivery
	status     string
	lastStatus *int
	lastError  *string
}

func (r *deliveryRow) listScanTargets() []any {
	d := &r.d
	return []any{&d.ID, &d.SubscriptionID, &d.EventID, &d.EventType, &d.EventTime, &r.status, &d.Attempts, &d.NextAttemptAt,
		&d.LastAttemptAt, &r.lastStatus, &r.lastError, &d.DeliveredAt, &d.ExpiresAt, &d.CreatedAt}
}

func (r *deliveryRow) toDelivery() domain.Delivery {
	d := r.d
	d.Status = domain.DeliveryStatus(r.status)
	if r.lastStatus != nil {
		d.LastResponseStatus = *r.lastStatus
	}
	if r.lastError != nil {
		d.LastError = *r.lastError
	}
	return d
}

func scanDelivery(row pgx.Row) (domain.Delivery, error) {
	var cols deliveryRow
	err := row.Scan(cols.listScanTargets()...)
	return cols.toDelivery(), err
}

func scanAttempt(row pgx.CollectableRow) (domain.Attempt, error) {
	var (
		a          domain.Attempt
		status     *int
		durationMS int64
		errText    *string
	)
	err := row.Scan(&a.Number, &a.AttemptedAt, &status, &durationMS, &errText)
	if status != nil {
		a.ResponseStatus = *status
	}
	if errText != nil {
		a.Error = *errText
	}
	a.Duration = time.Duration(durationMS) * time.Millisecond
	return a, err
}

func toNullableInt(value int) *int {
	if value == 0 {
		return nil
	}
	return &value
}

func toNullableText(value string) *string {
	if value == "" {
		return nil
	}
	return &value
}
