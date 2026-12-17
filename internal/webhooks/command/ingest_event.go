package command

import (
	"context"
	"encoding/json"
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/clock"
	"github.com/kumi-blocks/libs/kumi-core/go/ids"

	"github.com/kumi-blocks/nagare/internal/webhooks/domain"
)

type IngestEventDeps struct {
	UnitOfWork    domain.UnitOfWork
	Subscriptions domain.SubscriptionRepository
	Deliveries    domain.DeliveryRepository
	Catalog       domain.Catalog
	Contracts     domain.Contracts
	IDs           *ids.Generator
	Clock         clock.Clock
	MaxAge        time.Duration
}

// IngestEvent keeps an event once and creates one delivery per subscription that receives it. The event id and
// the (subscription, event) pair are unique, so reading the same event again creates nothing (ADR-0020). An event of a
// product the tenant does not contract is neither kept nor delivered (ADR 08 section 8, ADR 25).
type IngestEvent struct {
	deps IngestEventDeps
}

func NewIngestEvent(deps IngestEventDeps) *IngestEvent {
	return &IngestEvent{deps: deps}
}

// ErrInvalidEventData marks an event that can never be delivered; the consumer sends it to the dead letter topic.
type ErrInvalidEventData struct {
	EventID ids.UUID
}

func (e ErrInvalidEventData) Error() string {
	return "event " + e.EventID.String() + " data is not JSON"
}

func (uc *IngestEvent) Execute(ctx context.Context, event domain.Event) (created int, err error) {
	if !uc.deps.Catalog.Contains(event.Type) {
		return 0, nil
	}
	ctx, span := startWebhooksSpan(ctx, "ingest_event")
	defer func() { endWebhooksSpan(span, err) }()
	if !json.Valid(event.Data) {
		return 0, ErrInvalidEventData{EventID: event.ID}
	}
	products, err := readContractedProducts(ctx, uc.deps.Contracts)
	if err != nil {
		return 0, err
	}
	if !domain.IsContracted(event.Type, products) {
		return 0, nil
	}
	now := uc.deps.Clock.Now()
	event.ReceivedAt = now
	err = uc.deps.UnitOfWork.RunInTx(ctx, func(ctx context.Context) error {
		if _, insertErr := uc.deps.Deliveries.InsertEvent(ctx, event); insertErr != nil {
			return insertErr
		}
		receivers, listErr := uc.deps.Subscriptions.ListReceivers(ctx, event.Time)
		if listErr != nil {
			return listErr
		}
		deliveries := make([]domain.Delivery, 0, len(receivers))
		for _, sub := range receivers {
			if !sub.Receives(event.Type, event.Time) {
				continue
			}
			id, idErr := uc.deps.IDs.NewV7()
			if idErr != nil {
				return idErr
			}
			deliveries = append(deliveries, domain.NewDelivery(id, sub.ID, event, now, uc.deps.MaxAge))
		}
		if len(deliveries) == 0 {
			return nil
		}
		var insertErr error
		created, insertErr = uc.deps.Deliveries.InsertDeliveries(ctx, deliveries)
		return insertErr
	})
	return created, err
}
