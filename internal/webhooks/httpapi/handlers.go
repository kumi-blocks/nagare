package httpapi

import (
	"context"
	"strconv"
	"strings"
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/errs"
	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-core/go/page"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"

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

type EventPath struct {
	EventID string `path:"event_id" format:"uuid" doc:"Event id"`
}

type listEventsInput struct {
	Cursor string   `query:"cursor" doc:"next_cursor of the previous read, with the same types. Absent: start at the oldest retained event."`
	Types  []string `query:"types" maxItems:"50" doc:"Only these event types or prefixes ending in .*, comma separated."`
	Limit  int32    `query:"limit" minimum:"1" maximum:"500" default:"100" doc:"Events per page"`
	Wait   int32    `query:"wait" minimum:"0" maximum:"20" default:"0" doc:"Seconds to hold an empty read open until an event arrives"`
}

type eventPageOutput struct {
	Body EventPage
}

type getEventInput struct {
	EventPath
}

type streamEventOutput struct {
	Body StreamEvent
}

type recoverInput struct {
	SubscriptionPath
	Body RecoverRequest
}

type recoverResultOutput struct {
	Body RecoverResult
}

type redeliverInput struct {
	EventPath
	Body RedeliverRequest
}

func (h *WebhookRoutes) listEventTypes(ctx context.Context, _ *listEventTypesInput) (*eventTypesOutput, error) {
	types, err := h.useCases.ListEventTypes.Execute(ctx)
	if err != nil {
		return nil, err
	}
	return &eventTypesOutput{Body: toEventTypeList(types)}, nil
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

func (h *WebhookRoutes) listEvents(ctx context.Context, in *listEventsInput) (*eventPageOutput, error) {
	var types domain.Filters
	if len(in.Types) > 0 {
		parsed, err := domain.ParseFilters(in.Types)
		if err != nil {
			return nil, err
		}
		types = parsed
	}
	filterHash, err := hashStreamFilters(ctx, types)
	if err != nil {
		return nil, err
	}
	read := query.ReadEventStreamInput{Types: types, Limit: int(in.Limit), Wait: time.Duration(in.Wait) * time.Second}
	cursorID := ids.Nil
	if in.Cursor != "" {
		cursor, decodeErr := decodeStreamCursor(in.Cursor, filterHash)
		if decodeErr != nil {
			return nil, decodeErr
		}
		read.AfterSeq, read.HasCursor, cursorID = cursor.seq, true, cursor.id
	}
	out, err := h.useCases.ReadEventStream.Execute(ctx, read)
	if err != nil {
		return nil, err
	}
	body := EventPage{Data: make([]StreamEvent, 0, len(out.Events)), HasMore: out.HasMore}
	for _, e := range out.Events {
		event, convertErr := toStreamEvent(e)
		if convertErr != nil {
			return nil, convertErr
		}
		body.Data = append(body.Data, event)
		cursorID = e.ID
	}
	body.NextCursor = page.EncodeCursor(page.Cursor{Key: strconv.FormatInt(out.NextSeq, 10), ID: cursorID}, filterHash)
	return &eventPageOutput{Body: body}, nil
}

func (h *WebhookRoutes) getEvent(ctx context.Context, in *getEventInput) (*streamEventOutput, error) {
	id, err := parseID(in.EventID)
	if err != nil {
		return nil, err
	}
	found, err := h.useCases.GetEvent.Execute(ctx, id)
	if err != nil {
		return nil, err
	}
	event, err := toStreamEvent(found)
	if err != nil {
		return nil, err
	}
	return &streamEventOutput{Body: event}, nil
}

func (h *WebhookRoutes) recoverEvents(ctx context.Context, in *recoverInput) (*recoverResultOutput, error) {
	id, err := parseID(in.SubscriptionID)
	if err != nil {
		return nil, err
	}
	until := time.Now()
	if in.Body.Until != nil {
		until = *in.Body.Until
	}
	if !in.Body.Since.Before(until) {
		return nil, newInvalidField("body.until", "must be after since")
	}
	out, err := h.useCases.RecoverEvents.Execute(ctx, command.RecoverEventsInput{SubscriptionID: id, Since: in.Body.Since, Until: until})
	if err != nil {
		return nil, err
	}
	return &recoverResultOutput{Body: RecoverResult{Recovered: toInt32(out.Recovered), HasMore: out.HasMore, NextSince: toOptionalTimestamp(out.NextSince)}}, nil
}

func (h *WebhookRoutes) redeliverEvent(ctx context.Context, in *redeliverInput) (*deliveryOutput, error) {
	eventID, err := parseID(in.EventID)
	if err != nil {
		return nil, err
	}
	subscriptionID, err := ids.Parse(in.Body.SubscriptionID)
	if err != nil {
		return nil, newInvalidField("body.subscription_id", "must be a subscription id")
	}
	delivery, err := h.useCases.RedeliverEvent.Execute(ctx, command.RedeliverEventInput{EventID: eventID, SubscriptionID: subscriptionID})
	if err != nil {
		return nil, err
	}
	return &deliveryOutput{Body: toDelivery(delivery)}, nil
}

type streamCursor struct {
	seq int64
	id  ids.UUID
}

// hashStreamFilters binds a cursor to the types read and to the tenant of the token, so a cursor of another
// tenant or of other types is KUMI-0011.
func hashStreamFilters(ctx context.Context, types domain.Filters) (string, error) {
	tenant, err := tenancy.Require(ctx)
	if err != nil {
		return "", err
	}
	return page.HashFilters(page.Filters{"types": strings.Join(types.ToStrings(), ","), "tenant": tenant.ID.String()}), nil
}

func decodeStreamCursor(raw, filterHash string) (streamCursor, error) {
	cursor, err := page.DecodeCursor(raw, filterHash)
	if err != nil {
		return streamCursor{}, err
	}
	seq, err := strconv.ParseInt(cursor.Key, 10, 64)
	if err != nil || seq < 0 {
		return streamCursor{}, errs.New(errs.InvalidCursor, "the cursor is not valid for this request")
	}
	return streamCursor{seq: seq, id: cursor.ID}, nil
}
