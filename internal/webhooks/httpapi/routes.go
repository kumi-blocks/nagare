package httpapi

import (
	"context"
	"log/slog"
	"net/http"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"

	"github.com/kumi-labs/platform-nagare/internal/platform/httpkit"
	"github.com/kumi-labs/platform-nagare/internal/webhooks/command"
	"github.com/kumi-labs/platform-nagare/internal/webhooks/query"
)

var webhooksTracer = otel.Tracer("github.com/kumi-labs/platform-nagare/internal/webhooks/httpapi")

type UseCases struct {
	ListEventTypes       *query.ListEventTypes
	CreateSubscription   *command.CreateSubscription
	UpdateSubscription   *command.UpdateSubscription
	DeleteSubscription   *command.DeleteSubscription
	RotateSecret         *command.RotateSecret
	GetSubscription      *query.GetSubscription
	ListSubscriptions    *query.ListSubscriptions
	ListDeliveries       *query.ListDeliveries
	GetDelivery          *query.GetDelivery
	RetryDelivery        *command.RetryDelivery
	ReplayDeadDeliveries *command.ReplayDeadDeliveries
}

type WebhookRoutes struct {
	useCases UseCases
	logger   *slog.Logger
}

var _ httpkit.Routes = (*WebhookRoutes)(nil)

func NewWebhookRoutes(useCases UseCases, logger *slog.Logger) *WebhookRoutes {
	return &WebhookRoutes{useCases: useCases, logger: logger}
}

func (h *WebhookRoutes) Register(mux *http.ServeMux, authenticate func(http.Handler) http.Handler) {
	handle := func(pattern, useCase string, fn func(w http.ResponseWriter, r *http.Request) error) {
		mux.Handle(pattern, authenticate(h.wrap(useCase, fn)))
	}
	handle("GET /v1/event-types", "list_event_types", h.listEventTypes)
	handle("POST /v1/subscriptions", "create_subscription", h.createSubscription)
	handle("GET /v1/subscriptions", "list_subscriptions", h.listSubscriptions)
	handle("GET /v1/subscriptions/{subscription_id}", "get_subscription", h.getSubscription)
	handle("PATCH /v1/subscriptions/{subscription_id}", "update_subscription", h.updateSubscription)
	handle("DELETE /v1/subscriptions/{subscription_id}", "delete_subscription", h.deleteSubscription)
	handle("POST /v1/subscriptions/{subscription_id}/secret/rotate", "rotate_secret", h.rotateSecret)
	handle("GET /v1/subscriptions/{subscription_id}/deliveries", "list_deliveries", h.listDeliveries)
	handle("GET /v1/subscriptions/{subscription_id}/deliveries/{delivery_id}", "get_delivery", h.getDelivery)
	handle("POST /v1/subscriptions/{subscription_id}/deliveries/{delivery_id}/retry", "retry_delivery", h.retryDelivery)
	handle("POST /v1/subscriptions/{subscription_id}/replays", "replay_dead_deliveries", h.replayDeadDeliveries)
}

func (h *WebhookRoutes) wrap(useCase string, fn func(w http.ResponseWriter, r *http.Request) error) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, span := webhooksTracer.Start(r.Context(), "handler."+useCase, trace.WithSpanKind(trace.SpanKindServer))
		defer span.End()
		r = r.WithContext(ctx)
		if err := fn(w, r); err != nil {
			httpkit.WriteError(w, r, h.logger, err)
		}
	})
}

func (h *WebhookRoutes) respond(ctx context.Context, w http.ResponseWriter, status int, body any) error {
	if err := httpkit.WriteJSON(w, status, body); err != nil {
		h.logger.WarnContext(ctx, "write response failed", "error", err)
	}
	return nil
}
