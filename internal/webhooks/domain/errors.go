package domain

import (
	"github.com/kumi-blocks/libs/kumi-core/go/errs"

	"github.com/kumi-blocks/nagare/internal/errcodes"
)

var (
	ErrInvalidWebhookURL        = errcodes.InvalidWebhookURL
	ErrUnknownEventType         = errcodes.UnknownEventType
	ErrSubscriptionLimitReached = errcodes.SubscriptionLimitReached
	ErrDeliveryNotRetryable     = errcodes.DeliveryNotRetryable
	ErrCursorExpired            = errcodes.CursorExpired
	ErrSubscriptionDisabled     = errcodes.SubscriptionDisabled
	ErrEventTypeNotSubscribed   = errcodes.EventTypeNotSubscribed
)

func newUnknownEventType(filter string) error {
	return errs.Newf(ErrUnknownEventType, "event type filter %q matches no event type; see GET /nagare/v1/event-types", filter)
}

func newInvalidFilters(message string) error {
	return errs.New(errs.ValidationFailed, "the request has invalid fields").
		WithFields(errs.FieldError{Field: "event_types", Code: errs.InvalidField.Code, Message: message})
}

func NewInvalidWebhookURL(reason string) error {
	return errs.Newf(ErrInvalidWebhookURL, "the webhook url is not allowed: %s", reason)
}
