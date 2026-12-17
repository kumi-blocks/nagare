package errcodes

import "github.com/kumi-blocks/libs/kumi-core/go/errs"

var (
	InvalidWebhookURL        = errs.Define("NAGARE-0001", "invalid_webhook_url", 422, 3, "Invalid webhook URL")
	UnknownEventType         = errs.Define("NAGARE-0002", "unknown_event_type", 422, 3, "Unknown event type")
	SubscriptionLimitReached = errs.Define("NAGARE-0003", "subscription_limit_reached", 422, 9, "Subscription limit reached")
	DeliveryNotRetryable     = errs.Define("NAGARE-0004", "delivery_not_retryable", 409, 9, "Delivery not retryable")
)

// ListCatalog is every code the service answers besides the chain ones; the contract test fails when a route
// declares none of them.
func ListCatalog() []errs.Definition {
	return []errs.Definition{
		InvalidWebhookURL, UnknownEventType, SubscriptionLimitReached, DeliveryNotRetryable,
		errs.NotFound, errs.InvalidCursor, errs.LicenseExpired,
	}
}
