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
	uow        domain.UnitOfWork
	deliveries domain.DeliveryRepository
	audit      domain.AuditTrail
	clock      clock.Clock
	maxAge     time.Duration
}

func NewRetryDelivery(uow domain.UnitOfWork, deliveries domain.DeliveryRepository, audit domain.AuditTrail, c clock.Clock, maxAge time.Duration) *RetryDelivery {
	return &RetryDelivery{uow: uow, deliveries: deliveries, audit: audit, clock: c, maxAge: maxAge}
}

func (uc *RetryDelivery) Execute(ctx context.Context, in RetryDeliveryInput) (out domain.Delivery, err error) {
	ctx, span := startWebhooksSpan(ctx, "retry_delivery")
	defer func() { endWebhooksSpan(span, err) }()
	now := uc.clock.Now()
	err = uc.uow.RunInTx(ctx, func(ctx context.Context) error {
		var requeueErr error
		if out, requeueErr = uc.deliveries.RequeueDelivery(ctx, in.SubscriptionID, in.DeliveryID, now, now.Add(uc.maxAge)); requeueErr != nil {
			return requeueErr
		}
		return uc.audit.RecordAudit(ctx, domain.NewDeliveryRetriedAudit(out, now))
	})
	return out, err
}
