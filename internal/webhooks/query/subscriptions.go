package query

import (
	"context"

	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-core/go/page"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"

	"github.com/kumi-blocks/nagare/internal/webhooks/domain"
)

type ListEventTypes struct {
	catalog   domain.Catalog
	contracts domain.Contracts
}

func NewListEventTypes(catalog domain.Catalog, contracts domain.Contracts) *ListEventTypes {
	return &ListEventTypes{catalog: catalog, contracts: contracts}
}

// Execute lists the types the tenant can subscribe to: those of the products it contracted and their extensions (ADR 25, ADR 41).
func (uc *ListEventTypes) Execute(ctx context.Context) ([]domain.EventType, error) {
	tenant, err := tenancy.Require(ctx)
	if err != nil {
		return nil, err
	}
	modules, ok := uc.contracts.ListModules(tenant.ID)
	if !ok {
		return nil, domain.ErrTenantNotInRegistry
	}
	return uc.catalog.KeepContracted(modules).ListTypes(), nil
}

type GetSubscription struct {
	subscriptions domain.SubscriptionReader
}

func NewGetSubscription(subscriptions domain.SubscriptionReader) *GetSubscription {
	return &GetSubscription{subscriptions: subscriptions}
}

func (uc *GetSubscription) Execute(ctx context.Context, id ids.UUID) (out domain.Subscription, err error) {
	ctx, span := startWebhooksSpan(ctx, "get_subscription")
	defer func() { endWebhooksSpan(span, err) }()
	return uc.subscriptions.GetSubscription(ctx, id)
}

type ListSubscriptions struct {
	subscriptions domain.SubscriptionReader
}

func NewListSubscriptions(subscriptions domain.SubscriptionReader) *ListSubscriptions {
	return &ListSubscriptions{subscriptions: subscriptions}
}

func (uc *ListSubscriptions) Execute(ctx context.Context, req page.Request) (out page.Page[domain.Subscription], err error) {
	ctx, span := startWebhooksSpan(ctx, "list_subscriptions")
	defer func() { endWebhooksSpan(span, err) }()
	items, err := uc.subscriptions.ListSubscriptions(ctx, req)
	if err != nil {
		return out, err
	}
	return page.Build(items, req, func(s domain.Subscription) page.Cursor { return page.Cursor{ID: s.ID} }), nil
}
