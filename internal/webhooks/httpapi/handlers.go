package httpapi

import (
	"context"
	"strconv"
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/errs"
	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-core/go/page"

	"github.com/kumi-blocks/nagare/internal/webhooks/command"
	"github.com/kumi-blocks/nagare/internal/webhooks/domain"
	"github.com/kumi-blocks/nagare/internal/webhooks/query"
)

const (
	noStore          = "no-store"
	statusQueryParam = "status"
)

type SubscriptionPath struct {
	SubscriptionID string `path:"subscription_id" format:"uuid" doc:"Subscription id"`
}

type DeliveryPath struct {
	SubscriptionID string `path:"subscription_id" format:"uuid" doc:"Subscription id"`
	DeliveryID     string `path:"delivery_id" format:"uuid" doc:"Delivery id"`
}

type PageQuery struct {
	Limit  int32  `query:"limit" minimum:"1" maximum:"200" default:"50" doc:"Items per page"`
	Cursor string `query:"cursor" doc:"Opaque value of page.next_cursor. Only valid with the same filters."`
}

type listEventTypesInput struct{}

type eventTypesOutput struct {
	Body EventTypeList
}

type createSubscriptionInput struct {
	Body CreateSubscriptionRequest
}

type createdSubscriptionOutput struct {
	CacheControl string `header:"Cache-Control" doc:"no-store: the body carries a secret."`
	Body         SubscriptionWithSecret
}

type listSubscriptionsInput struct {
	PageQuery
}

type subscriptionListOutput struct {
	Body SubscriptionList
}

type getSubscriptionInput struct {
	SubscriptionPath
}

type subscriptionOutput struct {
	Body Subscription
}

type updateSubscriptionInput struct {
	SubscriptionPath
	Body UpdateSubscriptionRequest
}

type deleteSubscriptionInput struct {
	SubscriptionPath
}

type rotateSecretInput struct {
	SubscriptionPath
	Body *RotateSecretRequest `required:"false"`
}

type secretRotationOutput struct {
	CacheControl string `header:"Cache-Control" doc:"no-store: the body carries a secret."`
	Body         SecretRotation
}

type listDeliveriesInput struct {
	SubscriptionPath
	Status string `query:"status" enum:"pending,delivered,dead" doc:"Only deliveries in this status"`
	PageQuery
}

type deliveryListOutput struct {
	Body DeliveryList
}

type getDeliveryInput struct {
	DeliveryPath
}

type deliveryDetailOutput struct {
	Body DeliveryDetail
}

type retryDeliveryInput struct {
	DeliveryPath
}

type deliveryOutput struct {
	Body Delivery
}

type replayInput struct {
	SubscriptionPath
	Body ReplayRequest
}

type replayResultOutput struct {
	Body ReplayResult
}

func (h *WebhookRoutes) listEventTypes(_ context.Context, _ *listEventTypesInput) (*eventTypesOutput, error) {
	return &eventTypesOutput{Body: toEventTypeList(h.useCases.ListEventTypes.Execute())}, nil
}

func (h *WebhookRoutes) createSubscription(ctx context.Context, in *createSubscriptionInput) (*createdSubscriptionOutput, error) {
	filters, err := domain.ParseFilters(in.Body.EventTypes)
	if err != nil {
		return nil, err
	}
	out, err := h.useCases.CreateSubscription.Execute(ctx, command.CreateSubscriptionInput{URL: in.Body.URL, EventTypes: filters, Description: in.Body.Description})
	if err != nil {
		return nil, err
	}
	return &createdSubscriptionOutput{
		CacheControl: noStore,
		Body:         SubscriptionWithSecret{Subscription: toSubscription(out.Subscription), Secret: out.Secret.Format()},
	}, nil
}

func (h *WebhookRoutes) listSubscriptions(ctx context.Context, in *listSubscriptionsInput) (*subscriptionListOutput, error) {
	req, err := in.parsePage(nil)
	if err != nil {
		return nil, err
	}
	found, err := h.useCases.ListSubscriptions.Execute(ctx, req)
	if err != nil {
		return nil, err
	}
	return &subscriptionListOutput{Body: toSubscriptionList(found)}, nil
}

func (h *WebhookRoutes) getSubscription(ctx context.Context, in *getSubscriptionInput) (*subscriptionOutput, error) {
	id, err := parseID(in.SubscriptionID)
	if err != nil {
		return nil, err
	}
	sub, err := h.useCases.GetSubscription.Execute(ctx, id)
	if err != nil {
		return nil, err
	}
	return &subscriptionOutput{Body: toSubscription(sub)}, nil
}

func (h *WebhookRoutes) updateSubscription(ctx context.Context, in *updateSubscriptionInput) (*subscriptionOutput, error) {
	id, err := parseID(in.SubscriptionID)
	if err != nil {
		return nil, err
	}
	change, err := buildSubscriptionChange(in.Body)
	if err != nil {
		return nil, err
	}
	sub, err := h.useCases.UpdateSubscription.Execute(ctx, command.UpdateSubscriptionInput{SubscriptionID: id, Change: change})
	if err != nil {
		return nil, err
	}
	return &subscriptionOutput{Body: toSubscription(sub)}, nil
}

func buildSubscriptionChange(body UpdateSubscriptionRequest) (domain.SubscriptionChange, error) {
	if body.URL == nil && body.EventTypes == nil && body.Description == nil && body.Status == nil {
		return domain.SubscriptionChange{}, newInvalidField("body", "send at least one of url, event_types, description and status")
	}
	change := domain.SubscriptionChange{URL: body.URL, Description: body.Description}
	if body.Status != nil {
		status := domain.SubscriptionStatus(*body.Status)
		change.Status = &status
	}
	if body.EventTypes != nil {
		filters, err := domain.ParseFilters(body.EventTypes)
		if err != nil {
			return domain.SubscriptionChange{}, err
		}
		change.EventTypes = filters
	}
	return change, nil
}

func (h *WebhookRoutes) deleteSubscription(ctx context.Context, in *deleteSubscriptionInput) (*struct{}, error) {
	id, err := parseID(in.SubscriptionID)
	if err != nil {
		return nil, err
	}
	if err := h.useCases.DeleteSubscription.Execute(ctx, id); err != nil {
		return nil, err
	}
	return nil, nil
}

func (h *WebhookRoutes) rotateSecret(ctx context.Context, in *rotateSecretInput) (*secretRotationOutput, error) {
	id, err := parseID(in.SubscriptionID)
	if err != nil {
		return nil, err
	}
	overlap := domain.DefaultSecretOverlap
	if in.Body != nil && in.Body.OverlapSeconds != nil {
		overlap = time.Duration(*in.Body.OverlapSeconds) * time.Second
	}
	out, err := h.useCases.RotateSecret.Execute(ctx, command.RotateSecretInput{SubscriptionID: id, Overlap: overlap})
	if err != nil {
		return nil, err
	}
	return &secretRotationOutput{
		CacheControl: noStore,
		Body:         SecretRotation{Secret: out.Secret.Format(), PreviousSecretExpiresAt: toOptionalTimestamp(out.PreviousSecretExpiresAt)},
	}, nil
}

func (h *WebhookRoutes) listDeliveries(ctx context.Context, in *listDeliveriesInput) (*deliveryListOutput, error) {
	id, err := parseID(in.SubscriptionID)
	if err != nil {
		return nil, err
	}
	req, err := in.parsePage(page.Filters{statusQueryParam: in.Status})
	if err != nil {
		return nil, err
	}
	found, err := h.useCases.ListDeliveries.Execute(ctx, query.ListDeliveriesInput{
		Filter: domain.DeliveryFilter{SubscriptionID: id, Status: domain.DeliveryStatus(in.Status)},
		Page:   req,
	})
	if err != nil {
		return nil, err
	}
	return &deliveryListOutput{Body: toDeliveryList(found)}, nil
}

func (h *WebhookRoutes) getDelivery(ctx context.Context, in *getDeliveryInput) (*deliveryDetailOutput, error) {
	subscriptionID, deliveryID, err := in.parseIDs()
	if err != nil {
		return nil, err
	}
	found, err := h.useCases.GetDelivery.Execute(ctx, subscriptionID, deliveryID)
	if err != nil {
		return nil, err
	}
	return &deliveryDetailOutput{Body: toDeliveryDetail(found.Delivery, found.Attempts)}, nil
}

func (h *WebhookRoutes) retryDelivery(ctx context.Context, in *retryDeliveryInput) (*deliveryOutput, error) {
	subscriptionID, deliveryID, err := in.parseIDs()
	if err != nil {
		return nil, err
	}
	delivery, err := h.useCases.RetryDelivery.Execute(ctx, command.RetryDeliveryInput{SubscriptionID: subscriptionID, DeliveryID: deliveryID})
	if err != nil {
		return nil, err
	}
	return &deliveryOutput{Body: toDelivery(delivery)}, nil
}

func (h *WebhookRoutes) replayDeadDeliveries(ctx context.Context, in *replayInput) (*replayResultOutput, error) {
	id, err := parseID(in.SubscriptionID)
	if err != nil {
		return nil, err
	}
	if !in.Body.Since.Before(in.Body.Until) {
		return nil, newInvalidField("body.until", "must be after since")
	}
	replayed, err := h.useCases.ReplayDeadDeliveries.Execute(ctx, command.ReplayDeadDeliveriesInput{SubscriptionID: id, Since: in.Body.Since, Until: in.Body.Until})
	if err != nil {
		return nil, err
	}
	return &replayResultOutput{Body: ReplayResult{Replayed: toInt32(replayed)}}, nil
}

func (q PageQuery) parsePage(filters page.Filters) (page.Request, error) {
	return page.ParseRequest(strconv.Itoa(int(q.Limit)), q.Cursor, filters)
}

func (p DeliveryPath) parseIDs() (ids.UUID, ids.UUID, error) {
	subscriptionID, err := parseID(p.SubscriptionID)
	if err != nil {
		return ids.Nil, ids.Nil, err
	}
	deliveryID, err := parseID(p.DeliveryID)
	return subscriptionID, deliveryID, err
}

func parseID(raw string) (ids.UUID, error) {
	id, err := ids.Parse(raw)
	if err != nil {
		return ids.Nil, errs.Wrap(errs.ValidationFailed, err, "the path has an invalid id")
	}
	return id, nil
}

func newInvalidField(field, message string) error {
	return errs.New(errs.ValidationFailed, "the request has invalid fields").
		WithFields(errs.FieldError{Field: field, Code: errs.InvalidField.Code, Message: message})
}
