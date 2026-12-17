package domain

import (
	"encoding/json"
	"net/http"
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/ids"
)

type DisabledReason string

const (
	DisabledEndpointGone DisabledReason = "endpoint_gone"
	DisabledFailing      DisabledReason = "failing"

	SubscriptionDisabledType = "nagare.subscription.disabled.v1"
	nagareSource             = "/nagare"
)

// DisablePolicy turns a subscription off when its endpoint answers 410 Gone, or keeps failing for After with no
// silence longer than Gap between two failures (ADR 18).
type DisablePolicy struct {
	After time.Duration
	Gap   time.Duration
}

func DefaultDisablePolicy() DisablePolicy {
	return DisablePolicy{After: 5 * 24 * time.Hour, Gap: 24 * time.Hour}
}

// EndpointFailure is the failure streak of a subscription after one more failed attempt.
type EndpointFailure struct {
	ConsecutiveFailures int
	FailingSince        time.Time
}

// DecideDisable says whether an attempt turns the subscription off, and why.
func (p DisablePolicy) DecideDisable(outcome AttemptOutcome, failure EndpointFailure, now time.Time) (DisabledReason, bool) {
	if outcome.ResponseStatus == http.StatusGone {
		return DisabledEndpointGone, true
	}
	if p.After > 0 && !failure.FailingSince.IsZero() && now.Sub(failure.FailingSince) >= p.After {
		return DisabledFailing, true
	}
	return "", false
}

// SubscriptionResource is a subscription as GET /nagare/v1/subscriptions/{id} answers it; it is the data of the
// events Nagare emits about a subscription.
type SubscriptionResource struct {
	ID             string     `json:"id"`
	URL            string     `json:"url"`
	EventTypes     []string   `json:"event_types"`
	Description    string     `json:"description,omitempty"`
	Status         string     `json:"status"`
	Version        int64      `json:"version"`
	CreatedAt      time.Time  `json:"created_at"`
	UpdatedAt      time.Time  `json:"updated_at"`
	DisabledAt     *time.Time `json:"disabled_at,omitempty"`
	DisabledReason string     `json:"disabled_reason,omitempty"`
}

func (s Subscription) ToResource() SubscriptionResource {
	return SubscriptionResource{
		ID:             s.ID.String(),
		URL:            s.URL,
		EventTypes:     s.EventTypes.ToStrings(),
		Description:    s.Description,
		Status:         string(s.Status),
		Version:        s.Version,
		CreatedAt:      toAPITime(s.CreatedAt),
		UpdatedAt:      toAPITime(s.UpdatedAt),
		DisabledAt:     toOptionalAPITime(s.DisabledAt),
		DisabledReason: string(s.DisabledReason),
	}
}

// NewSubscriptionDisabledEvent is the notice of a disabled subscription, delivered to the tenant's other
// subscriptions and read on the event stream.
func NewSubscriptionDisabledEvent(id ids.UUID, s Subscription) (Event, error) {
	data, err := json.Marshal(s.ToResource())
	if err != nil {
		return Event{}, err
	}
	return Event{
		ID:      id,
		Type:    SubscriptionDisabledType,
		Source:  nagareSource,
		Subject: s.ID.String(),
		Time:    *s.DisabledAt,
		Data:    data,
	}, nil
}

func toAPITime(t time.Time) time.Time {
	return t.UTC().Truncate(time.Millisecond)
}

func toOptionalAPITime(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	v := toAPITime(*t)
	return &v
}
