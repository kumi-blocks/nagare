package domain

import (
	"math"
	"time"
)

// RetryPolicy decides when a failed delivery is tried again, when it dies and how long a failing endpoint is
// left alone (ADR-0020).
type RetryPolicy struct {
	Schedule         []time.Duration
	Jitter           float64
	MaxRetryAfter    time.Duration
	MaxAge           time.Duration
	CircuitThreshold int
	CircuitBaseDelay time.Duration
	CircuitMaxDelay  time.Duration
}

func DefaultRetryPolicy() RetryPolicy {
	return RetryPolicy{
		Schedule:         []time.Duration{30 * time.Second, 2 * time.Minute, 10 * time.Minute, 30 * time.Minute, time.Hour, 2 * time.Hour, 4 * time.Hour},
		Jitter:           0.2,
		MaxRetryAfter:    4 * time.Hour,
		MaxAge:           72 * time.Hour,
		CircuitThreshold: 5,
		CircuitBaseDelay: 30 * time.Second,
		CircuitMaxDelay:  30 * time.Minute,
	}
}

func (p RetryPolicy) ComputeNextAttempt(attempts int, outcome AttemptOutcome, now time.Time, random func() float64) time.Time {
	step := p.Schedule[min(max(attempts-1, 0), len(p.Schedule)-1)]
	delay := time.Duration(float64(step) * (1 + p.Jitter*(2*random()-1)))
	if outcome.RetryAfter > 0 {
		delay = max(delay, min(outcome.RetryAfter, p.MaxRetryAfter))
	}
	return now.Add(delay)
}

// ComputeBlockedUntil opens the circuit of a subscription once its endpoint failed CircuitThreshold times in a
// row: the wait doubles from CircuitBaseDelay up to CircuitMaxDelay. Below the threshold it returns nil.
func (p RetryPolicy) ComputeBlockedUntil(consecutiveFailures int, now time.Time) *time.Time {
	if consecutiveFailures < p.CircuitThreshold {
		return nil
	}
	exponent := float64(consecutiveFailures - p.CircuitThreshold)
	delay := time.Duration(math.Min(float64(p.CircuitBaseDelay)*math.Pow(2, exponent), float64(p.CircuitMaxDelay)))
	until := now.Add(delay)
	return &until
}

// DecideResult turns an outcome into the delivery's next state.
func (p RetryPolicy) DecideResult(due DueDelivery, outcome AttemptOutcome, now time.Time, random func() float64) AttemptResult {
	attempts := due.Delivery.Attempts + 1
	result := AttemptResult{
		DeliveryID:     due.Delivery.ID,
		SubscriptionID: due.Delivery.SubscriptionID,
		Attempts:       attempts,
		LeasedUntil:    due.LeasedUntil,
		Attempt: Attempt{
			AttemptedAt:    now,
			ResponseStatus: outcome.ResponseStatus,
			Duration:       outcome.Duration,
			Error:          outcome.DescribeError(),
		},
	}
	switch {
	case outcome.IsSuccess():
		result.Status, result.DeliveredAt, result.Succeeded = DeliveryDelivered, &now, true
	case !now.Before(due.Delivery.ExpiresAt):
		result.Status = DeliveryDead
	default:
		next := p.ComputeNextAttempt(attempts, outcome, now, random)
		result.Status, result.NextAttemptAt = DeliveryPending, &next
	}
	return result
}
