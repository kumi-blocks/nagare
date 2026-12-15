package httpapi

import (
	"net/http"
	"time"

	"github.com/kumi-labs/kumi-core/go/page"
	webhooksrest "github.com/kumi-labs/platform-nagare/api/gen/go/webhooks/v1/rest"

	"github.com/kumi-labs/platform-nagare/internal/platform/httpkit"
	"github.com/kumi-labs/platform-nagare/internal/webhooks/command"
	"github.com/kumi-labs/platform-nagare/internal/webhooks/contract"
	"github.com/kumi-labs/platform-nagare/internal/webhooks/domain"
	"github.com/kumi-labs/platform-nagare/internal/webhooks/query"
)

const (
	maxURLLength     = 2048
	cacheControl     = "Cache-Control"
	noStore          = "no-store"
	statusQueryParam = "status"
)

var (
	allowedSubscriptionStatuses = []string{string(domain.SubscriptionActive), string(domain.SubscriptionPaused)}
	allowedDeliveryStatuses     = []string{string(domain.DeliveryPending), string(domain.DeliveryDelivered), string(domain.DeliveryDead)}
)

func (h *WebhookRoutes) listEventTypes(w http.ResponseWriter, r *http.Request) error {
	return h.respond(r.Context(), w, http.StatusOK, contract.ToEventTypeList(h.useCases.ListEventTypes.Execute()))
}

func (h *WebhookRoutes) createSubscription(w http.ResponseWriter, r *http.Request) error {
	var body webhooksrest.CreateSubscriptionRequest
	if err := httpkit.DecodeBody(w, r, &body, "url", "event_types"); err != nil {
		return err
	}
	var problems httpkit.FieldErrors
	problems.CheckLength("url", body.Url, 1, maxURLLength)
	description := readOptional(body.Description)
	problems.CheckLength("description", description, 0, domain.MaxDescriptionLength)
	if err := problems.ToError(); err != nil {
		return err
	}
	filters, err := domain.ParseFilters(body.EventTypes)
	if err != nil {
		return err
	}
	out, err := h.useCases.CreateSubscription.Execute(r.Context(), command.CreateSubscriptionInput{URL: body.Url, EventTypes: filters, Description: description})
	if err != nil {
		return err
	}
	w.Header().Set(cacheControl, noStore)
	return h.respond(r.Context(), w, http.StatusCreated, contract.ToSubscriptionWithSecret(out.Subscription, out.Secret))
}

func (h *WebhookRoutes) listSubscriptions(w http.ResponseWriter, r *http.Request) error {
	if err := httpkit.CheckQueryValues(r.URL.Query()); err != nil {
		return err
	}
	req, err := page.ParseQuery(r.URL.Query(), nil)
	if err != nil {
		return err
	}
	found, err := h.useCases.ListSubscriptions.Execute(r.Context(), req)
	if err != nil {
		return err
	}
	return h.respond(r.Context(), w, http.StatusOK, contract.ToSubscriptionList(found))
}

func (h *WebhookRoutes) getSubscription(w http.ResponseWriter, r *http.Request) error {
	id, err := httpkit.ReadPathID(r, "subscription_id")
	if err != nil {
		return err
	}
	sub, err := h.useCases.GetSubscription.Execute(r.Context(), id)
	if err != nil {
		return err
	}
	return h.respond(r.Context(), w, http.StatusOK, contract.ToSubscription(sub))
}

func (h *WebhookRoutes) updateSubscription(w http.ResponseWriter, r *http.Request) error {
	id, err := httpkit.ReadPathID(r, "subscription_id")
	if err != nil {
		return err
	}
	change, err := readSubscriptionChange(w, r)
	if err != nil {
		return err
	}
	sub, err := h.useCases.UpdateSubscription.Execute(r.Context(), command.UpdateSubscriptionInput{SubscriptionID: id, Change: change})
	if err != nil {
		return err
	}
	return h.respond(r.Context(), w, http.StatusOK, contract.ToSubscription(sub))
}

func readSubscriptionChange(w http.ResponseWriter, r *http.Request) (domain.SubscriptionChange, error) {
	var body webhooksrest.UpdateSubscriptionRequest
	if err := httpkit.DecodeBody(w, r, &body); err != nil {
		return domain.SubscriptionChange{}, err
	}
	var problems httpkit.FieldErrors
	if body.Url == nil && body.EventTypes == nil && body.Description == nil && body.Status == nil {
		problems.Add("", "send at least one of url, event_types, description and status")
	}
	if body.Url != nil {
		problems.CheckLength("url", *body.Url, 1, maxURLLength)
	}
	if body.Description != nil {
		problems.CheckLength("description", *body.Description, 0, domain.MaxDescriptionLength)
	}
	if body.Status != nil {
		problems.CheckOneOf("status", string(*body.Status), allowedSubscriptionStatuses...)
	}
	if err := problems.ToError(); err != nil {
		return domain.SubscriptionChange{}, err
	}
	change := domain.SubscriptionChange{URL: body.Url, Description: body.Description}
	if body.Status != nil {
		status := domain.SubscriptionStatus(*body.Status)
		change.Status = &status
	}
	if body.EventTypes != nil {
		filters, err := domain.ParseFilters(*body.EventTypes)
		if err != nil {
			return domain.SubscriptionChange{}, err
		}
		change.EventTypes = filters
	}
	return change, nil
}

func (h *WebhookRoutes) deleteSubscription(w http.ResponseWriter, r *http.Request) error {
	id, err := httpkit.ReadPathID(r, "subscription_id")
	if err != nil {
		return err
	}
	if err := h.useCases.DeleteSubscription.Execute(r.Context(), id); err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

func (h *WebhookRoutes) rotateSecret(w http.ResponseWriter, r *http.Request) error {
	id, err := httpkit.ReadPathID(r, "subscription_id")
	if err != nil {
		return err
	}
	overlap, err := readOverlap(w, r)
	if err != nil {
		return err
	}
	out, err := h.useCases.RotateSecret.Execute(r.Context(), command.RotateSecretInput{SubscriptionID: id, Overlap: overlap})
	if err != nil {
		return err
	}
	w.Header().Set(cacheControl, noStore)
	return h.respond(r.Context(), w, http.StatusOK, contract.ToSecretRotation(out.Secret, out.PreviousSecretExpiresAt))
}

func readOverlap(w http.ResponseWriter, r *http.Request) (time.Duration, error) {
	if r.ContentLength == 0 {
		return domain.DefaultSecretOverlap, nil
	}
	var body webhooksrest.RotateSecretRequest
	if err := httpkit.DecodeBody(w, r, &body); err != nil {
		return 0, err
	}
	if body.OverlapSeconds == nil {
		return domain.DefaultSecretOverlap, nil
	}
	overlap := time.Duration(*body.OverlapSeconds) * time.Second
	if overlap < 0 || overlap > domain.MaxSecretOverlap {
		var problems httpkit.FieldErrors
		problems.Add("overlap_seconds", "must be between 0 and 604800")
		return 0, problems.ToError()
	}
	return overlap, nil
}

func (h *WebhookRoutes) listDeliveries(w http.ResponseWriter, r *http.Request) error {
	id, err := httpkit.ReadPathID(r, "subscription_id")
	if err != nil {
		return err
	}
	values := r.URL.Query()
	if err = httpkit.CheckQueryValues(values); err != nil {
		return err
	}
	status := values.Get(statusQueryParam)
	if status != "" {
		var problems httpkit.FieldErrors
		problems.CheckOneOf(statusQueryParam, status, allowedDeliveryStatuses...)
		if err = problems.ToError(); err != nil {
			return err
		}
	}
	req, err := page.ParseQuery(values, page.Filters{statusQueryParam: status})
	if err != nil {
		return err
	}
	found, err := h.useCases.ListDeliveries.Execute(r.Context(), query.ListDeliveriesInput{
		Filter: domain.DeliveryFilter{SubscriptionID: id, Status: domain.DeliveryStatus(status)},
		Page:   req,
	})
	if err != nil {
		return err
	}
	return h.respond(r.Context(), w, http.StatusOK, contract.ToDeliveryList(found))
}

func (h *WebhookRoutes) getDelivery(w http.ResponseWriter, r *http.Request) error {
	subscriptionID, err := httpkit.ReadPathID(r, "subscription_id")
	if err != nil {
		return err
	}
	deliveryID, err := httpkit.ReadPathID(r, "delivery_id")
	if err != nil {
		return err
	}
	found, err := h.useCases.GetDelivery.Execute(r.Context(), subscriptionID, deliveryID)
	if err != nil {
		return err
	}
	return h.respond(r.Context(), w, http.StatusOK, contract.ToDeliveryDetail(found.Delivery, found.Attempts))
}

func (h *WebhookRoutes) retryDelivery(w http.ResponseWriter, r *http.Request) error {
	subscriptionID, err := httpkit.ReadPathID(r, "subscription_id")
	if err != nil {
		return err
	}
	deliveryID, err := httpkit.ReadPathID(r, "delivery_id")
	if err != nil {
		return err
	}
	delivery, err := h.useCases.RetryDelivery.Execute(r.Context(), command.RetryDeliveryInput{SubscriptionID: subscriptionID, DeliveryID: deliveryID})
	if err != nil {
		return err
	}
	return h.respond(r.Context(), w, http.StatusAccepted, contract.ToDelivery(delivery))
}

func (h *WebhookRoutes) replayDeadDeliveries(w http.ResponseWriter, r *http.Request) error {
	id, err := httpkit.ReadPathID(r, "subscription_id")
	if err != nil {
		return err
	}
	var body webhooksrest.ReplayRequest
	if err = httpkit.DecodeBody(w, r, &body, "since", "until"); err != nil {
		return err
	}
	if !body.Since.Before(body.Until) {
		var problems httpkit.FieldErrors
		problems.Add("until", "must be after since")
		return problems.ToError()
	}
	replayed, err := h.useCases.ReplayDeadDeliveries.Execute(r.Context(), command.ReplayDeadDeliveriesInput{SubscriptionID: id, Since: body.Since, Until: body.Until})
	if err != nil {
		return err
	}
	return h.respond(r.Context(), w, http.StatusAccepted, contract.ToReplayResult(replayed))
}

func readOptional(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}
