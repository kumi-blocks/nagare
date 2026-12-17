package command

import (
	"context"
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/clock"
	"github.com/kumi-blocks/libs/kumi-core/go/errs"
	"github.com/kumi-blocks/libs/kumi-core/go/ids"

	"github.com/kumi-blocks/nagare/internal/webhooks/domain"
)

type EventDeliveryDeps struct {
	UnitOfWork    domain.UnitOfWork
	Subscriptions domain.SubscriptionRepository
	Deliveries    domain.DeliveryRepository
	Events        domain.EventReader
	Audit         domain.AuditTrail
	IDs           *ids.Generator
	Clock         clock.Clock
	MaxAge        time.Duration
	Retention     time.Duration
}

type RecoverEventsInput struct {
	SubscriptionID ids.UUID
	Since          time.Time
	Until          time.Time
}

// RecoverEvents sends again to a subscription every retained event of [Since, Until) it receives, delivered or not,
// with the same webhook-id (ADR 18). A pending delivery is left as it is, so calling again is safe.
type RecoverEvents struct {
	deps EventDeliveryDeps
}

func NewRecoverEvents(deps EventDeliveryDeps) *RecoverEvents {
	return &RecoverEvents{deps: deps}
}

func (uc *RecoverEvents) Execute(ctx context.Context, in RecoverEventsInput) (out domain.RecoverResult, err error) {
	ctx, span := startWebhooksSpan(ctx, "recover_events")
	defer func() { endWebhooksSpan(span, err) }()
	now := uc.deps.Clock.Now()
	cutoff := now.Add(-uc.deps.Retention)
	if in.Since.Before(cutoff) {
		return out, errs.New(errs.ValidationFailed, "the request has invalid fields").WithFields(errs.FieldError{
			Field: "body.since", Code: errs.InvalidField.Code, Message: "must be within the 30-day retention",
		})
	}
	err = uc.deps.UnitOfWork.RunInTx(ctx, func(ctx context.Context) error {
		sub, lockErr := lockReceivingSubscription(ctx, uc.deps.Subscriptions, in.SubscriptionID)
		if lockErr != nil {
			return lockErr
		}
		events, listErr := uc.deps.Deliveries.ListRecoverableEvents(ctx, domain.RecoverQuery{
			Subscription: sub,
			Since:        in.Since,
			Until:        in.Until,
			Cutoff:       cutoff,
			Limit:        domain.MaxRecoverBatch + 1,
		})
		if listErr != nil {
			return listErr
		}
		if len(events) > domain.MaxRecoverBatch {
			next := events[domain.MaxRecoverBatch].Time
			out.HasMore, out.NextSince = true, &next
			events = events[:domain.MaxRecoverBatch]
		}
		deliveries := make([]domain.Delivery, 0, len(events))
		for _, event := range events {
			id, idErr := uc.deps.IDs.NewV7()
			if idErr != nil {
				return idErr
			}
			deliveries = append(deliveries, domain.NewDelivery(id, sub.ID, event, now, uc.deps.MaxAge))
		}
		recovered, requeueErr := uc.deps.Deliveries.RequeueEventDeliveries(ctx, deliveries)
		if requeueErr != nil {
			return requeueErr
		}
		out.Recovered = recovered
		if recovered > 0 {
			if closeErr := uc.deps.Deliveries.CloseCircuit(ctx, sub.ID); closeErr != nil {
				return closeErr
			}
		}
		return uc.deps.Audit.RecordAudit(ctx, domain.NewRecoverRequestedAudit(sub.ID, in.Since, in.Until, out, now))
	})
	return out, err
}

func lockReceivingSubscription(ctx context.Context, subscriptions domain.SubscriptionRepository, id ids.UUID) (domain.Subscription, error) {
	sub, err := subscriptions.LockSubscription(ctx, id)
	if err != nil {
		return sub, err
	}
	if sub.IsDisabled() {
		return sub, newSubscriptionDisabled(id)
	}
	return sub, nil
}
