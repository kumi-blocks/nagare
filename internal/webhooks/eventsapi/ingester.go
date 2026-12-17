package eventsapi

import (
	"context"
	"errors"
	"log/slog"

	"github.com/kumi-blocks/libs/kumi-events/go/cloudevent"
	"github.com/kumi-blocks/libs/kumi-events/go/consumer"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"

	"github.com/kumi-blocks/nagare/internal/webhooks/command"
	"github.com/kumi-blocks/nagare/internal/webhooks/domain"
)

const (
	ConsumerName      = "platform-nagare-ingest"
	headerTraceParent = "traceparent"
)

type Ingester struct {
	ingest *command.IngestEvent
	logger *slog.Logger
}

func NewIngester(ingest *command.IngestEvent, logger *slog.Logger) *Ingester {
	return &Ingester{ingest: ingest, logger: logger}
}

func (i *Ingester) HandleEvent(ctx context.Context, event cloudevent.Event) error {
	tenant, err := tenancy.Require(ctx)
	if err != nil {
		return consumer.MarkPermanent(err)
	}
	if tenant.Resources.Schema == "" {
		i.logger.DebugContext(ctx, "event skipped, tenant has no webhooks", "event_id", event.ID.String(), "tenant_id", tenant.ID.String())
		return nil
	}
	created, err := i.ingest.Execute(ctx, domain.Event{
		ID:          event.ID,
		Type:        event.Type,
		Source:      event.Source,
		Subject:     event.Subject,
		Time:        event.Time,
		Data:        event.Data,
		TraceParent: cloudevent.BuildTraceHeaders(ctx)[headerTraceParent],
	})
	var invalid command.ErrInvalidEventData
	if errors.As(err, &invalid) {
		return consumer.MarkPermanent(err)
	}
	if err != nil {
		return err
	}
	if created > 0 {
		i.logger.DebugContext(ctx, "event ingested", "event_id", event.ID.String(), "event_type", event.Type, "deliveries", created)
	}
	return nil
}
