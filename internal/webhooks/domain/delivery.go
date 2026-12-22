package domain

import (
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/ids"
)

type DeliveryStatus string

const (
	DeliveryPending   DeliveryStatus = "pending"
	DeliveryDelivered DeliveryStatus = "delivered"
	DeliveryDead      DeliveryStatus = "dead"

	// EndedByExtensionOff is the last_error the client reads on a delivery that turning Nagare off ended.
	EndedByExtensionOff = "nagare was turned off before the delivery was sent"

	MaxReplayBatch = 10_000
)

type Delivery struct {
	ID                 ids.UUID
	SubscriptionID     ids.UUID
	EventID            ids.UUID
	EventType          string
	EventTime          time.Time
	Status             DeliveryStatus
	Attempts           int
	NextAttemptAt      *time.Time
	LastAttemptAt      *time.Time
	LastResponseStatus int
	LastError          string
	DeliveredAt        *time.Time
	ExpiresAt          time.Time
	CreatedAt          time.Time
}

func NewDelivery(id ids.UUID, subscriptionID ids.UUID, event Event, now time.Time, maxAge time.Duration) Delivery {
	return Delivery{
		ID:             id,
		SubscriptionID: subscriptionID,
		EventID:        event.ID,
		EventType:      event.Type,
		EventTime:      event.Time,
		Status:         DeliveryPending,
		NextAttemptAt:  &now,
		ExpiresAt:      now.Add(maxAge),
		CreatedAt:      now,
	}
}

func (d Delivery) IsRetryable() bool {
	return d.Status != DeliveryDelivered
}

// Attempt is one try of a delivery; the store numbers them, so the history survives a manual retry.
type Attempt struct {
	Number         int
	AttemptedAt    time.Time
	ResponseStatus int
	Duration       time.Duration
	Error          string
}

// DueDelivery is a claimed delivery with what sending it needs.
type DueDelivery struct {
	Delivery    Delivery
	Event       Event
	URL         string
	Secrets     []EncryptedSecret
	LeasedUntil time.Time
}

// AttemptOutcome is what an endpoint answered, or why there was no answer.
type AttemptOutcome struct {
	ResponseStatus int
	RetryAfter     time.Duration
	Duration       time.Duration
	Err            error
}

func (o AttemptOutcome) IsSuccess() bool {
	return o.Err == nil && o.ResponseStatus >= 200 && o.ResponseStatus < 300
}

func (o AttemptOutcome) DescribeError() string {
	if o.Err != nil {
		return o.Err.Error()
	}
	return ""
}

// AttemptResult is what one attempt changes: the delivery and the health of its subscription.
type AttemptResult struct {
	DeliveryID     ids.UUID
	SubscriptionID ids.UUID
	Attempts       int
	Attempt        Attempt
	Status         DeliveryStatus
	NextAttemptAt  *time.Time
	DeliveredAt    *time.Time
	Succeeded      bool
	LeasedUntil    time.Time
}
