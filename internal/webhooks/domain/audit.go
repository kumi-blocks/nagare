package domain

import (
	"net/url"
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/ids"
)

const (
	AuditSubscriptionCreated    = "subscription.created"
	AuditSubscriptionUpdated    = "subscription.updated"
	AuditSubscriptionDeleted    = "subscription.deleted"
	AuditSubscriptionDisabled   = "subscription.disabled"
	AuditSecretRotated          = "subscription.secret_rotated"
	AuditRecoverRequested       = "subscription.recover_requested"
	AuditDeadDeliveriesReplayed = "subscription.dead_deliveries_replayed"
	AuditDeliveryRetried        = "delivery.retried"
	AuditEventRedelivered       = "event.redelivered"

	AuditTargetSubscription = "subscription"
	AuditTargetDelivery     = "delivery"
	AuditTargetEvent        = "event"
)

// AuditRecord is one change to the tenant's webhooks that goes to its audit trail as nagare.audit.recorded.v1
// (ADR 23). Details hold no personal data nor secrets: never the signing secret, and of the endpoint only its host.
type AuditRecord struct {
	Action     string
	TargetType string
	TargetID   string
	Reason     string
	Version    int64
	Details    map[string]any
	OccurredAt time.Time
}

func NewSubscriptionAudit(action string, s Subscription, now time.Time) AuditRecord {
	return AuditRecord{
		Action:     action,
		TargetType: AuditTargetSubscription,
		TargetID:   s.ID.String(),
		Version:    s.Version,
		Details:    describeSubscription(s),
		OccurredAt: now,
	}
}

// NewSubscriptionUpdatedAudit lists the fields the change touched along with the state after it.
func NewSubscriptionUpdatedAudit(before, after Subscription, now time.Time) AuditRecord {
	record := NewSubscriptionAudit(AuditSubscriptionUpdated, after, now)
	var changed []string
	if before.URL != after.URL {
		changed = append(changed, "url")
	}
	if !equalFilters(before.EventTypes, after.EventTypes) {
		changed = append(changed, "event_types")
	}
	if before.Description != after.Description {
		changed = append(changed, "description")
	}
	if before.Status != after.Status {
		changed = append(changed, "status")
		record.Details["previous_status"] = string(before.Status)
	}
	record.Details["changed_fields"] = changed
	return record
}

func NewSubscriptionDisabledAudit(s Subscription, reason DisabledReason, now time.Time) AuditRecord {
	record := NewSubscriptionAudit(AuditSubscriptionDisabled, s, now)
	record.Reason = string(reason)
	return record
}

func NewSecretRotatedAudit(subscriptionID ids.UUID, overlap time.Duration, now time.Time) AuditRecord {
	return AuditRecord{
		Action:     AuditSecretRotated,
		TargetType: AuditTargetSubscription,
		TargetID:   subscriptionID.String(),
		Details:    map[string]any{"overlap_seconds": int64(overlap / time.Second)},
		OccurredAt: now,
	}
}

func NewRecoverRequestedAudit(subscriptionID ids.UUID, since, until time.Time, result RecoverResult, now time.Time) AuditRecord {
	details := map[string]any{"since": since, "until": until, "recovered": result.Recovered, "has_more": result.HasMore}
	return AuditRecord{Action: AuditRecoverRequested, TargetType: AuditTargetSubscription, TargetID: subscriptionID.String(), Details: details, OccurredAt: now}
}

func NewDeadDeliveriesReplayedAudit(subscriptionID ids.UUID, since, until time.Time, replayed int, now time.Time) AuditRecord {
	details := map[string]any{"since": since, "until": until, "replayed": replayed}
	return AuditRecord{Action: AuditDeadDeliveriesReplayed, TargetType: AuditTargetSubscription, TargetID: subscriptionID.String(), Details: details, OccurredAt: now}
}

func NewDeliveryRetriedAudit(d Delivery, now time.Time) AuditRecord {
	return AuditRecord{
		Action:     AuditDeliveryRetried,
		TargetType: AuditTargetDelivery,
		TargetID:   d.ID.String(),
		Details:    map[string]any{"subscription_id": d.SubscriptionID.String(), "event_type": d.EventType, "status": string(d.Status)},
		OccurredAt: now,
	}
}

func NewEventRedeliveredAudit(d Delivery, now time.Time) AuditRecord {
	return AuditRecord{
		Action:     AuditEventRedelivered,
		TargetType: AuditTargetEvent,
		TargetID:   d.EventID.String(),
		Details:    map[string]any{"subscription_id": d.SubscriptionID.String(), "delivery_id": d.ID.String(), "event_type": d.EventType},
		OccurredAt: now,
	}
}

func describeSubscription(s Subscription) map[string]any {
	return map[string]any{"event_types": s.EventTypes.ToStrings(), "status": string(s.Status), "url_host": readURLHost(s.URL)}
}

func readURLHost(rawURL string) string {
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return ""
	}
	return parsed.Host
}
