package command

import (
	"context"
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/clock"
	"github.com/kumi-blocks/libs/kumi-core/go/ids"

	"github.com/kumi-blocks/nagare/internal/webhooks/domain"
)

type ReplayDeadDeliveriesInput struct {
	SubscriptionID ids.UUID
	Since          time.Time
	Until          time.Time
}

// ReplayDeadDeliveries queues again the dead deliveries whose event happened in [Since, Until). A second call
// finds them pending, not dead, so it is idempotent by state.
type ReplayDeadDeliveries struct {
	deliveries domain.DeliveryRepository
	clock      clock.Clock
	maxAge     time.Duration
}

func NewReplayDeadDeliveries(deliveries domain.DeliveryRepository, c clock.Clock, maxAge time.Duration) *ReplayDeadDeliveries {
	return &ReplayDeadDeliveries{deliveries: deliveries, clock: c, maxAge: maxAge}
}

func (uc *ReplayDeadDeliveries) Execute(ctx context.Context, in ReplayDeadDeliveriesInput) (replayed int, err error) {
	ctx, span := startWebhooksSpan(ctx, "replay_dead_deliveries")
	defer func() { endWebhooksSpan(span, err) }()
	now := uc.clock.Now()
	return uc.deliveries.RequeueDeadDeliveries(ctx, domain.ReplayRequest{
		SubscriptionID: in.SubscriptionID,
		Since:          in.Since,
		Until:          in.Until,
		Limit:          domain.MaxReplayBatch,
		Now:            now,
		ExpiresAt:      now.Add(uc.maxAge),
	})
}
