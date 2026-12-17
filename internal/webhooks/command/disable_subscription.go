package command

import (
	"context"

	"github.com/kumi-blocks/libs/kumi-core/go/clock"
	"github.com/kumi-blocks/libs/kumi-core/go/ids"

	"github.com/kumi-blocks/nagare/internal/webhooks/domain"
)

type DisableSubscriptionDeps struct {
	UnitOfWork    domain.UnitOfWork
	Subscriptions domain.SubscriptionRepository
	Audit         domain.AuditTrail
	Ingest        *IngestEvent
	IDs           *ids.Generator
	Clock         clock.Clock
}

// DisableSubscription turns a subscription off and, in the same transaction, adds the
// nagare.subscription.disabled.v1 notice to the tenant's stream, which delivers it to the other subscriptions
// (ADR 18), and records the change in the tenant's audit trail with the system as actor (ADR 23).
type DisableSubscription struct {
	deps DisableSubscriptionDeps
}

func NewDisableSubscription(deps DisableSubscriptionDeps) *DisableSubscription {
	return &DisableSubscription{deps: deps}
}

// Execute returns the disabled subscription, or false when it was already disabled or is gone.
func (uc *DisableSubscription) Execute(ctx context.Context, id ids.UUID, reason domain.DisabledReason) (out domain.Subscription, disabled bool, err error) {
	ctx, span := startWebhooksSpan(ctx, "disable_subscription")
	defer func() { endWebhooksSpan(span, err) }()
	err = uc.deps.UnitOfWork.RunInTx(ctx, func(ctx context.Context) error {
		now := uc.deps.Clock.Now()
		sub, changed, disableErr := uc.deps.Subscriptions.DisableSubscription(ctx, id, reason, now)
		if disableErr != nil || !changed {
			return disableErr
		}
		eventID, idErr := uc.deps.IDs.NewV7()
		if idErr != nil {
			return idErr
		}
		event, eventErr := domain.NewSubscriptionDisabledEvent(eventID, sub)
		if eventErr != nil {
			return eventErr
		}
		if _, ingestErr := uc.deps.Ingest.Execute(ctx, event); ingestErr != nil {
			return ingestErr
		}
		if auditErr := uc.deps.Audit.RecordAudit(ctx, domain.NewSubscriptionDisabledAudit(sub, reason, now)); auditErr != nil {
			return auditErr
		}
		out, disabled = sub, true
		return nil
	})
	return out, disabled, err
}
