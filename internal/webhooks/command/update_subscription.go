package command

import (
	"context"

	"github.com/kumi-blocks/libs/kumi-core/go/clock"
	"github.com/kumi-blocks/libs/kumi-core/go/ids"

	"github.com/kumi-blocks/nagare/internal/webhooks/domain"
)

type UpdateSubscriptionInput struct {
	SubscriptionID ids.UUID
	Change         domain.SubscriptionChange
}

type UpdateSubscription struct {
	uow           domain.UnitOfWork
	subscriptions domain.SubscriptionRepository
	audit         domain.AuditTrail
	guard         domain.URLGuard
	catalog       domain.Catalog
	contracts     domain.Contracts
	clock         clock.Clock
}

func NewUpdateSubscription(uow domain.UnitOfWork, subscriptions domain.SubscriptionRepository, audit domain.AuditTrail, guard domain.URLGuard, catalog domain.Catalog, contracts domain.Contracts, c clock.Clock) *UpdateSubscription {
	return &UpdateSubscription{uow: uow, subscriptions: subscriptions, audit: audit, guard: guard, catalog: catalog, contracts: contracts, clock: c}
}

func (uc *UpdateSubscription) Execute(ctx context.Context, in UpdateSubscriptionInput) (out domain.Subscription, err error) {
	ctx, span := startWebhooksSpan(ctx, "update_subscription")
	defer func() { endWebhooksSpan(span, err) }()

	if in.Change.EventTypes != nil {
		products, readErr := readContractedProducts(ctx, uc.contracts)
		if readErr != nil {
			return out, readErr
		}
		if err = uc.catalog.CheckContractedFilters(in.Change.EventTypes, products); err != nil {
			return out, err
		}
	}
	if in.Change.URL != nil {
		if err = uc.guard.CheckURL(ctx, *in.Change.URL); err != nil {
			return out, err
		}
	}
	err = uc.uow.RunInTx(ctx, func(ctx context.Context) error {
		current, lockErr := uc.subscriptions.LockSubscription(ctx, in.SubscriptionID)
		if lockErr != nil {
			return lockErr
		}
		now := uc.clock.Now()
		changed, modified := current.ApplyChange(in.Change, now)
		out = changed
		if !modified {
			return nil
		}
		if updateErr := uc.subscriptions.UpdateSubscription(ctx, changed); updateErr != nil {
			return updateErr
		}
		return uc.audit.RecordAudit(ctx, domain.NewSubscriptionUpdatedAudit(current, changed, now))
	})
	return out, err
}
