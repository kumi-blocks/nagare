package command

import (
	"context"

	"github.com/kumi-blocks/libs/kumi-core/go/clock"
	"github.com/kumi-blocks/libs/kumi-core/go/ids"

	"github.com/kumi-blocks/nagare/internal/webhooks/domain"
)

type DeleteSubscription struct {
	uow           domain.UnitOfWork
	subscriptions domain.SubscriptionRepository
	audit         domain.AuditTrail
	clock         clock.Clock
}

func NewDeleteSubscription(uow domain.UnitOfWork, subscriptions domain.SubscriptionRepository, audit domain.AuditTrail, c clock.Clock) *DeleteSubscription {
	return &DeleteSubscription{uow: uow, subscriptions: subscriptions, audit: audit, clock: c}
}

func (uc *DeleteSubscription) Execute(ctx context.Context, id ids.UUID) (err error) {
	ctx, span := startWebhooksSpan(ctx, "delete_subscription")
	defer func() { endWebhooksSpan(span, err) }()
	return uc.uow.RunInTx(ctx, func(ctx context.Context) error {
		sub, lockErr := uc.subscriptions.LockSubscription(ctx, id)
		if lockErr != nil {
			return lockErr
		}
		if deleteErr := uc.subscriptions.DeleteSubscription(ctx, id); deleteErr != nil {
			return deleteErr
		}
		return uc.audit.RecordAudit(ctx, domain.NewSubscriptionAudit(domain.AuditSubscriptionDeleted, sub, uc.clock.Now()))
	})
}
