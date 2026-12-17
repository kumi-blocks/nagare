package domain

import (
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/ids"
)

type SubscriptionStatus string

const (
	SubscriptionActive   SubscriptionStatus = "active"
	SubscriptionPaused   SubscriptionStatus = "paused"
	SubscriptionDisabled SubscriptionStatus = "disabled"

	MaxDescriptionLength = 255
)

type Subscription struct {
	ID          ids.UUID
	URL         string
	EventTypes  Filters
	Description string
	Status      SubscriptionStatus
	Version     int64
	CreatedAt   time.Time
	UpdatedAt   time.Time
	// DisabledAt and DisabledReason are set while Nagare keeps the subscription disabled (ADR 18).
	DisabledAt     *time.Time
	DisabledReason DisabledReason
}

func NewSubscription(id ids.UUID, url string, filters Filters, description string, now time.Time) Subscription {
	return Subscription{
		ID:          id,
		URL:         url,
		EventTypes:  filters,
		Description: description,
		Status:      SubscriptionActive,
		Version:     1,
		CreatedAt:   now,
		UpdatedAt:   now,
	}
}

// SubscriptionChange holds only the fields a PATCH sent.
type SubscriptionChange struct {
	URL         *string
	EventTypes  Filters
	Description *string
	Status      *SubscriptionStatus
}

// ApplyChange returns the subscription after the change and whether anything changed.
func (s Subscription) ApplyChange(change SubscriptionChange, now time.Time) (Subscription, bool) {
	next := s
	if change.URL != nil {
		next.URL = *change.URL
	}
	if change.EventTypes != nil {
		next.EventTypes = change.EventTypes
	}
	if change.Description != nil {
		next.Description = *change.Description
	}
	if change.Status != nil {
		next.Status = *change.Status
	}
	if next.Status != SubscriptionDisabled {
		next.DisabledAt, next.DisabledReason = nil, ""
	}
	if next.URL == s.URL && equalFilters(next.EventTypes, s.EventTypes) && next.Description == s.Description && next.Status == s.Status {
		return s, false
	}
	next.Version++
	next.UpdatedAt = now
	return next, true
}

func (s Subscription) IsDisabled() bool {
	return s.Status == SubscriptionDisabled
}

// Receives says whether an event of this type and time creates a delivery: the subscription matches the
// type, existed when the event happened and is not disabled, so re-reading old events never backfills a new
// subscription and a disabled one gets its events back only through recover.
func (s Subscription) Receives(eventType string, eventTime time.Time) bool {
	return !s.IsDisabled() && s.EventTypes.Match(eventType) && !eventTime.Before(s.CreatedAt)
}

func equalFilters(a, b Filters) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
