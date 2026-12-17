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
	guard         domain.URLGuard
	catalog       domain.Catalog
	clock         clock.Clock
}

func NewUpdateSubscription(uow domain.UnitOfWork, subscriptions domain.SubscriptionRepository, guard domain.URLGuard, catalog domain.Catalog, c clock.Clock) *UpdateSubscription {
	return &UpdateSubscription{uow: uow, subscriptions: subscriptions, guard: guard, catalog: catalog, clock: c}
}

func (uc *UpdateSubscription) Execute(ctx context.Context, in UpdateSubscriptionInput) (out domain.Subscription, err error) {
	ctx, span := startWebhooksSpan(ctx, "update_subscription")
	defer func() { endWebhooksSpan(span, err) }()

	if in.Change.EventTypes != nil {
		if err = uc.catalog.CheckFilters(in.Change.EventTypes); err != nil {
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
		changed, modified := current.ApplyChange(in.Change, uc.clock.Now())
		out = changed
		if !modified {
			return nil
		}
		return uc.subscriptions.UpdateSubscription(ctx, changed)
	})
	return out, err
}
