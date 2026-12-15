package command

import (
	"context"

	"github.com/kumi-labs/kumi-core/go/ids"

	"github.com/kumi-labs/platform-nagare/internal/webhooks/domain"
)

type DeleteSubscription struct {
	subscriptions domain.SubscriptionRepository
}

func NewDeleteSubscription(subscriptions domain.SubscriptionRepository) *DeleteSubscription {
	return &DeleteSubscription{subscriptions: subscriptions}
}

func (uc *DeleteSubscription) Execute(ctx context.Context, id ids.UUID) (err error) {
	ctx, span := startWebhooksSpan(ctx, "delete_subscription")
	defer func() { endWebhooksSpan(span, err) }()
	return uc.subscriptions.DeleteSubscription(ctx, id)
}
