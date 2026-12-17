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
	subscriptionColumns = `id, url, event_types, description, status, version, created_at, updated_at, disabled_at, disabled_reason`

	lockSubscriptionCount = `SELECT pg_advisory_xact_lock(hashtextextended('nagare.subscriptions.' || current_setting('kumi.tenant_id'), 0))`

	insertSubscription = `INSERT INTO subscriptions
    (id, tenant_id, url, event_types, description, status, version, created_at, updated_at)
VALUES ($1, current_setting('kumi.tenant_id')::uuid, $2, $3, $4, $5, $6, $7, $8)`

	insertSecret = `INSERT INTO subscription_secrets (subscription_id, tenant_id, version, ciphertext, created_at, expires_at)
VALUES ($1, current_setting('kumi.tenant_id')::uuid, $2, $3, $4, $5)`

	// updateSubscription starts a fresh circuit and failure streak when the subscription leaves disabled.
	updateSubscription = `UPDATE subscriptions
SET url = $2, event_types = $3, description = $4, status = $5, version = $6, updated_at = $7,
    disabled_at = $8, disabled_reason = $9,
    consecutive_failures = CASE WHEN status = 'disabled' AND $5 <> 'disabled' THEN 0 ELSE consecutive_failures END,
    blocked_until = CASE WHEN status = 'disabled' AND $5 <> 'disabled' THEN NULL ELSE blocked_until END,
    failing_since = CASE WHEN status = 'disabled' AND $5 <> 'disabled' THEN NULL ELSE failing_since END,
    last_failure_at = CASE WHEN status = 'disabled' AND $5 <> 'disabled' THEN NULL ELSE last_failure_at END
WHERE id = $1`

	disableSubscription = `UPDATE subscriptions
SET status = 'disabled', disabled_reason = $2, disabled_at = $3, version = version + 1, updated_at = $3
WHERE id = $1 AND status <> 'disabled'
RETURNING ` + subscriptionColumns
)

func (s *Store) CountSubscriptionsForUpdate(ctx context.Context) (int, error) {
	var count int
	err := s.runOperation(ctx, "count_subscriptions", func(ctx context.Context, tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, lockSubscriptionCount); err != nil {
			return fmt.Errorf("postgres: lock subscriptions: %w", err)
		}
		return tx.QueryRow(ctx, `SELECT count(*) FROM subscriptions`).Scan(&count)
	})
	return count, err
}

func (s *Store) InsertSubscription(ctx context.Context, sub domain.Subscription, secret domain.EncryptedSecret) error {
	return s.runOperation(ctx, "insert_subscription", func(ctx context.Context, tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, insertSubscription, sub.ID, sub.URL, sub.EventTypes.ToStrings(), sub.Description,
			string(sub.Status), sub.Version, sub.CreatedAt, sub.UpdatedAt); err != nil {
			return fmt.Errorf("postgres: insert subscription: %w", err)
		}
		return insertEncryptedSecret(ctx, tx, sub.ID, secret)
	})
}

func (s *Store) LockSubscription(ctx context.Context, id ids.UUID) (domain.Subscription, error) {
	var sub domain.Subscription
	err := s.runOperation(ctx, "lock_subscription", func(ctx context.Context, tx pgx.Tx) error {
		found, err := scanSubscription(tx.QueryRow(ctx, `SELECT `+subscriptionColumns+` FROM subscriptions WHERE id = $1 FOR UPDATE`, id))
		sub = found
		return mapNotFound(err, id)
	})
	return sub, err
}

func (s *Store) UpdateSubscription(ctx context.Context, sub domain.Subscription) error {
	return s.runOperation(ctx, "update_subscription", func(ctx context.Context, tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, updateSubscription, sub.ID, sub.URL, sub.EventTypes.ToStrings(), sub.Description,
			string(sub.Status), sub.Version, sub.UpdatedAt, sub.DisabledAt, toNullableText(string(sub.DisabledReason))); err != nil {
			return fmt.Errorf("postgres: update subscription: %w", err)
		}
		return nil
	})
}

func (s *Store) DeleteSubscription(ctx context.Context, id ids.UUID) error {
	return s.runOperation(ctx, "delete_subscription", func(ctx context.Context, tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `DELETE FROM subscriptions WHERE id = $1`, id)
		if err != nil {
			return fmt.Errorf("postgres: delete subscription: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return newSubscriptionNotFound(id)
		}
		return nil
	})
}

func (s *Store) ReadActiveSecret(ctx context.Context, subscriptionID ids.UUID) (domain.EncryptedSecret, error) {
	var secret domain.EncryptedSecret
	err := s.runOperation(ctx, "read_active_secret", func(ctx context.Context, tx pgx.Tx) error {
		err := tx.QueryRow(ctx, `SELECT version, ciphertext, created_at, expires_at FROM subscription_secrets
			WHERE subscription_id = $1 AND expires_at IS NULL`, subscriptionID).
			Scan(&secret.Version, &secret.Ciphertext, &secret.CreatedAt, &secret.ExpiresAt)
		return mapNotFound(err, subscriptionID)
	})
	return secret, err
}

// SaveRotation keeps only the new secret and, while it overlaps, the one it replaced.
func (s *Store) SaveRotation(ctx context.Context, subscriptionID ids.UUID, rotation domain.SecretRotation) error {
	return s.runOperation(ctx, "save_rotation", func(ctx context.Context, tx pgx.Tx) error {
		keepFrom := rotation.Current.Version
		if rotation.Previous != nil {
			keepFrom = rotation.Previous.Version
		}
		if _, err := tx.Exec(ctx, `DELETE FROM subscription_secrets WHERE subscription_id = $1 AND version < $2`, subscriptionID, keepFrom); err != nil {
			return fmt.Errorf("postgres: drop old secrets: %w", err)
		}
		if rotation.Previous != nil {
			if _, err := tx.Exec(ctx, `UPDATE subscription_secrets SET expires_at = $3 WHERE subscription_id = $1 AND version = $2`,
				subscriptionID, rotation.Previous.Version, rotation.Previous.ExpiresAt); err != nil {
				return fmt.Errorf("postgres: expire previous secret: %w", err)
			}
		}
		return insertEncryptedSecret(ctx, tx, subscriptionID, rotation.Current)
	})
}

func (s *Store) ListReceivers(ctx context.Context, eventTime time.Time) ([]domain.Subscription, error) {
	var subs []domain.Subscription
	err := s.runOperation(ctx, "list_receivers", func(ctx context.Context, tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `SELECT `+subscriptionColumns+` FROM subscriptions WHERE created_at <= $1 AND status <> 'disabled'`, eventTime)
		if err != nil {
			return fmt.Errorf("postgres: list receivers: %w", err)
		}
		subs, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (domain.Subscription, error) { return scanSubscription(row) })
		return err
	})
	return subs, err
}

func (s *Store) DisableSubscription(ctx context.Context, id ids.UUID, reason domain.DisabledReason, now time.Time) (domain.Subscription, bool, error) {
	var (
		sub      domain.Subscription
		disabled bool
	)
	err := s.runOperation(ctx, "disable_subscription", func(ctx context.Context, tx pgx.Tx) error {
		found, err := scanSubscription(tx.QueryRow(ctx, disableSubscription, id, string(reason), now))
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("postgres: disable subscription: %w", err)
		}
		sub, disabled = found, true
		return nil
	})
	return sub, disabled, err
}

func (s *Store) GetSubscription(ctx context.Context, id ids.UUID) (domain.Subscription, error) {
	var sub domain.Subscription
	err := s.runReadOperation(ctx, "get_subscription", func(ctx context.Context, tx pgx.Tx) error {
		found, err := scanSubscription(tx.QueryRow(ctx, `SELECT `+subscriptionColumns+` FROM subscriptions WHERE id = $1`, id))
		sub = found
		return mapNotFound(err, id)
	})
	return sub, err
}

func (s *Store) ListSubscriptions(ctx context.Context, req page.Request) ([]domain.Subscription, error) {
	var subs []domain.Subscription
	err := s.runReadOperation(ctx, "list_subscriptions", func(ctx context.Context, tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `SELECT `+subscriptionColumns+` FROM subscriptions
			WHERE ($1::uuid IS NULL OR id < $1) ORDER BY id DESC LIMIT $2`, readAfterID(req), req.FetchLimit())
		if err != nil {
			return fmt.Errorf("postgres: list subscriptions: %w", err)
		}
		subs, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (domain.Subscription, error) { return scanSubscription(row) })
		return err
	})
	return subs, err
}

func insertEncryptedSecret(ctx context.Context, tx pgx.Tx, subscriptionID ids.UUID, secret domain.EncryptedSecret) error {
	if _, err := tx.Exec(ctx, insertSecret, subscriptionID, secret.Version, secret.Ciphertext, secret.CreatedAt, secret.ExpiresAt); err != nil {
		return fmt.Errorf("postgres: insert secret: %w", err)
	}
	return nil
}

func scanSubscription(row pgx.Row) (domain.Subscription, error) {
	var (
		sub     domain.Subscription
		filters []string
		status  string
		reason  *string
	)
	if err := row.Scan(&sub.ID, &sub.URL, &filters, &sub.Description, &status, &sub.Version, &sub.CreatedAt, &sub.UpdatedAt,
		&sub.DisabledAt, &reason); err != nil {
		return domain.Subscription{}, err
	}
	sub.Status = domain.SubscriptionStatus(status)
	if reason != nil {
		sub.DisabledReason = domain.DisabledReason(*reason)
	}
	sub.EventTypes = make(domain.Filters, len(filters))
	for i, f := range filters {
		sub.EventTypes[i] = domain.Filter(f)
	}
	return sub, nil
}

func mapNotFound(err error, id ids.UUID) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return newSubscriptionNotFound(id)
	}
	return err
}

func newSubscriptionNotFound(id ids.UUID) error {
	return errs.Newf(errs.NotFound, "subscription %s does not exist", id)
}

func (s *Store) ListStoredSecrets(ctx context.Context) ([]domain.StoredSecret, error) {
	var secrets []domain.StoredSecret
	err := s.runOperation(ctx, "list_stored_secrets", func(ctx context.Context, tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `SELECT subscription_id, version, ciphertext FROM subscription_secrets ORDER BY subscription_id, version`)
		if err != nil {
			return fmt.Errorf("postgres: list stored secrets: %w", err)
		}
		secrets, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (domain.StoredSecret, error) {
			var secret domain.StoredSecret
			return secret, row.Scan(&secret.SubscriptionID, &secret.Version, &secret.Ciphertext)
		})
		return err
	})
	return secrets, err
}

func (s *Store) ReplaceCiphertext(ctx context.Context, secret domain.StoredSecret, ciphertext string) (bool, error) {
	var replaced bool
	err := s.runOperation(ctx, "replace_ciphertext", func(ctx context.Context, tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `UPDATE subscription_secrets SET ciphertext = $4
			WHERE subscription_id = $1 AND version = $2 AND ciphertext = $3`,
			secret.SubscriptionID, secret.Version, secret.Ciphertext, ciphertext)
		if err != nil {
			return fmt.Errorf("postgres: replace ciphertext: %w", err)
		}
		replaced = tag.RowsAffected() == 1
		return nil
	})
	return replaced, err
}
