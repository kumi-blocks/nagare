package query

import (
	"context"

	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-core/go/page"

	"github.com/kumi-blocks/nagare/internal/webhooks/domain"
)

type ListDeliveriesInput struct {
	Filter domain.DeliveryFilter
	Page   page.Request
}

type ListDeliveries struct {
	deliveries domain.DeliveryReader
}

func NewListDeliveries(deliveries domain.DeliveryReader) *ListDeliveries {
	return &ListDeliveries{deliveries: deliveries}
}

func (uc *ListDeliveries) Execute(ctx context.Context, in ListDeliveriesInput) (out page.Page[domain.Delivery], err error) {
	ctx, span := startWebhooksSpan(ctx, "list_deliveries")
	defer func() { endWebhooksSpan(span, err) }()
	items, err := uc.deliveries.ListDeliveries(ctx, in.Filter, in.Page)
	if err != nil {
		return out, err
	}
	return page.Build(items, in.Page, func(d domain.Delivery) page.Cursor { return page.Cursor{ID: d.ID} }), nil
}

type GetDeliveryOutput struct {
	Delivery domain.Delivery
	Attempts []domain.Attempt
}

type GetDelivery struct {
	deliveries domain.DeliveryReader
}

func NewGetDelivery(deliveries domain.DeliveryReader) *GetDelivery {
	return &GetDelivery{deliveries: deliveries}
}

func (uc *GetDelivery) Execute(ctx context.Context, subscriptionID, deliveryID ids.UUID) (out GetDeliveryOutput, err error) {
	ctx, span := startWebhooksSpan(ctx, "get_delivery")
	defer func() { endWebhooksSpan(span, err) }()
	out.Delivery, out.Attempts, err = uc.deliveries.GetDelivery(ctx, subscriptionID, deliveryID)
	return out, err
}
