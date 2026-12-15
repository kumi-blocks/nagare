package command

import (
	"context"
	"log/slog"
	"time"

	"github.com/kumi-labs/kumi-core/go/clock"

	"github.com/kumi-labs/platform-nagare/internal/webhooks/domain"
)

const DefaultRetention = 30 * 24 * time.Hour

// CleanUpDeliveries marks as dead the pending deliveries past their expiry, which covers paused and blocked
// subscriptions that are never tried, and deletes what is older than the retention.
type CleanUpDeliveries struct {
	deliveries domain.DeliveryRepository
	clock      clock.Clock
	retention  time.Duration
	metrics    dispatchMetrics
	logger     *slog.Logger
}

func NewCleanUpDeliveries(deliveries domain.DeliveryRepository, c clock.Clock, retention time.Duration, logger *slog.Logger) (*CleanUpDeliveries, error) {
	if retention <= 0 {
		retention = DefaultRetention
	}
	metrics, err := newDispatchMetrics()
	if err != nil {
		return nil, err
	}
	return &CleanUpDeliveries{deliveries: deliveries, clock: c, retention: retention, metrics: metrics, logger: logger}, nil
}

func (uc *CleanUpDeliveries) Execute(ctx context.Context) (err error) {
	ctx, span := startWebhooksSpan(ctx, "clean_up_deliveries")
	defer func() { endWebhooksSpan(span, err) }()
	now := uc.clock.Now()
	expired, err := uc.deliveries.ExpireDeliveries(ctx, now)
	if err != nil {
		return err
	}
	uc.metrics.recordDead(ctx, "expired", expired)
	if expired > 0 {
		uc.logger.InfoContext(ctx, "pending deliveries expired", "count", expired)
	}
	cutoff := now.Add(-uc.retention)
	for {
		purged, purgeErr := uc.deliveries.PurgeBefore(ctx, cutoff)
		if purgeErr != nil || purged == 0 {
			return purgeErr
		}
	}
}
