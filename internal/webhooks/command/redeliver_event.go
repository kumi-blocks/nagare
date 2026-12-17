package command

import (
	"context"

	"github.com/kumi-blocks/libs/kumi-core/go/errs"
	"github.com/kumi-blocks/libs/kumi-core/go/ids"

	"github.com/kumi-blocks/nagare/internal/webhooks/domain"
)

type RedeliverEventInput struct {
	EventID        ids.UUID
	SubscriptionID ids.UUID
}

// RedeliverEvent sends one retained event again to a subscription that receives its type, creating the delivery
// when there is none (ADR 18).
type RedeliverEvent struct {
	deps EventDeliveryDeps
}

func NewRedeliverEvent(deps EventDeliveryDeps) *RedeliverEvent {
	return &RedeliverEvent{deps: deps}
}

func (uc *RedeliverEvent) Execute(ctx context.Context, in RedeliverEventInput) (out domain.Delivery, err error) {
	ctx, span := startWebhooksSpan(ctx, "redeliver_event")
	defer func() { endWebhooksSpan(span, err) }()
	now := uc.deps.Clock.Now()
	err = uc.deps.UnitOfWork.RunInTx(ctx, func(ctx context.Context) error {
		sub, lockErr := lockReceivingSubscription(ctx, uc.deps.Subscriptions, in.SubscriptionID)
		if lockErr != nil {
			return lockErr
		}
		event, getErr := uc.deps.Events.GetEvent(ctx, in.EventID, now.Add(-uc.deps.Retention))
		if getErr != nil {
			return getErr
		}
		if !sub.EventTypes.Match(event.Type) {
			return errs.Newf(domain.ErrEventTypeNotSubscribed, "subscription %s does not receive %s; change its event_types first", sub.ID, event.Type)
		}
		id, idErr := uc.deps.IDs.NewV7()
		if idErr != nil {
			return idErr
		}
		var redeliverErr error
		out, redeliverErr = uc.deps.Deliveries.RedeliverEvent(ctx, domain.NewDelivery(id, sub.ID, event, now, uc.deps.MaxAge), now)
		if redeliverErr != nil {
			return redeliverErr
		}
		if closeErr := uc.deps.Deliveries.CloseCircuit(ctx, sub.ID); closeErr != nil {
			return closeErr
		}
		return uc.deps.Audit.RecordAudit(ctx, domain.NewEventRedeliveredAudit(out, now))
	})
	return out, err
}

func newSubscriptionDisabled(id ids.UUID) error {
	return errs.Newf(domain.ErrSubscriptionDisabled, "subscription %s is disabled; set its status to active first", id)
}
