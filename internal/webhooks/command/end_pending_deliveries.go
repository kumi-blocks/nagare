package command

import (
	"context"
	"log/slog"

	"github.com/kumi-blocks/libs/kumi-core/go/clock"

	"github.com/kumi-blocks/nagare/internal/webhooks/domain"
)

// EndPendingDeliveries ends what was waiting when the tenant turned Nagare off. The subscriptions stay as they are, and
// turning it on again sends none of these by itself (ADR 41 section 5).
type EndPendingDeliveries struct {
	deliveries domain.DeliveryRepository
	clock      clock.Clock
	metrics    dispatchMetrics
	logger     *slog.Logger
}

func NewEndPendingDeliveries(deliveries domain.DeliveryRepository, c clock.Clock, logger *slog.Logger) (*EndPendingDeliveries, error) {
	metrics, err := newDispatchMetrics()
	if err != nil {
		return nil, err
	}
	return &EndPendingDeliveries{deliveries: deliveries, clock: c, metrics: metrics, logger: logger}, nil
}

func (uc *EndPendingDeliveries) Execute(ctx context.Context) (err error) {
	ctx, span := startWebhooksSpan(ctx, "end_pending_deliveries")
	defer func() { endWebhooksSpan(span, err) }()
	ended, err := uc.deliveries.EndPendingDeliveries(ctx, uc.clock.Now(), domain.EndedByExtensionOff)
	if err != nil {
		return err
	}
	uc.metrics.recordDead(ctx, "extension_off", ended)
	if ended > 0 {
		uc.logger.InfoContext(ctx, "pending deliveries ended, nagare is off", "count", ended)
	}
	return nil
}
