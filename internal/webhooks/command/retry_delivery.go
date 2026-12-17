package command

import (
	"context"
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/clock"
	"github.com/kumi-blocks/libs/kumi-core/go/ids"

	"github.com/kumi-blocks/nagare/internal/webhooks/domain"
)

type RetryDeliveryInput struct {
	SubscriptionID ids.UUID
	DeliveryID     ids.UUID
}

// RetryDelivery revives a dead delivery with a fresh attempt count and expiry, or moves a pending one that no
// worker holds to now. A delivery being sent is left to its worker.
type RetryDelivery struct {
	deliveries domain.DeliveryRepository
	clock      clock.Clock
	maxAge     time.Duration
}

func NewRetryDelivery(deliveries domain.DeliveryRepository, c clock.Clock, maxAge time.Duration) *RetryDelivery {
	return &RetryDelivery{deliveries: deliveries, clock: c, maxAge: maxAge}
}

func (uc *RetryDelivery) Execute(ctx context.Context, in RetryDeliveryInput) (out domain.Delivery, err error) {
	ctx, span := startWebhooksSpan(ctx, "retry_delivery")
	defer func() { endWebhooksSpan(span, err) }()
	now := uc.clock.Now()
	return uc.deliveries.RequeueDelivery(ctx, in.SubscriptionID, in.DeliveryID, now, now.Add(uc.maxAge))
}
