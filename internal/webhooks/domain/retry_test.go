package domain

import (
	"errors"
	"testing"
	"time"
)

var start = time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

func fixedRandom(v float64) func() float64 { return func() float64 { return v } }

func TestComputeNextAttemptFollowsTheScheduleAndRepeatsItsLastStep(t *testing.T) {
	policy := DefaultRetryPolicy()
	cases := map[int]time.Duration{1: 30 * time.Second, 2: 2 * time.Minute, 7: 4 * time.Hour, 20: 4 * time.Hour}
	for attempts, want := range cases {
		if got := policy.ComputeNextAttempt(attempts, AttemptOutcome{}, start, fixedRandom(0.5)).Sub(start); got != want {
			t.Errorf("attempt %d: delay = %v, want %v", attempts, got, want)
		}
	}
}

func TestComputeNextAttemptStaysWithinTheJitter(t *testing.T) {
	policy := DefaultRetryPolicy()
	low := policy.ComputeNextAttempt(1, AttemptOutcome{}, start, fixedRandom(0)).Sub(start)
	high := policy.ComputeNextAttempt(1, AttemptOutcome{}, start, fixedRandom(0.999999)).Sub(start)
	if low != 24*time.Second || high < 35*time.Second || high > 36*time.Second {
		t.Fatalf("jitter range = [%v, %v], want [24s, 36s)", low, high)
	}
}

func TestComputeNextAttemptHonoursRetryAfterUpToTheCap(t *testing.T) {
	policy := DefaultRetryPolicy()
	got := policy.ComputeNextAttempt(1, AttemptOutcome{RetryAfter: 10 * time.Minute}, start, fixedRandom(0.5)).Sub(start)
	if got != 10*time.Minute {
		t.Errorf("retry-after 10m: delay = %v", got)
	}
	got = policy.ComputeNextAttempt(1, AttemptOutcome{RetryAfter: 48 * time.Hour}, start, fixedRandom(0.5)).Sub(start)
	if got != 4*time.Hour {
		t.Errorf("retry-after 48h: delay = %v, want the 4h cap", got)
	}
}

func TestComputeBlockedUntilOpensAtTheThresholdAndDoublesUpToTheMax(t *testing.T) {
	policy := DefaultRetryPolicy()
	if policy.ComputeBlockedUntil(4, start) != nil {
		t.Fatal("circuit open below the threshold")
	}
	cases := map[int]time.Duration{5: 30 * time.Second, 6: time.Minute, 8: 4 * time.Minute, 12: 30 * time.Minute, 100: 30 * time.Minute}
	for failures, want := range cases {
		if got := policy.ComputeBlockedUntil(failures, start).Sub(start); got != want {
			t.Errorf("%d failures: blocked for %v, want %v", failures, got, want)
		}
	}
}

func TestDecideResultMovesTheDeliveryToItsNextState(t *testing.T) {
	policy := DefaultRetryPolicy()
	due := DueDelivery{Delivery: Delivery{Attempts: 2, ExpiresAt: start.Add(time.Hour)}}

	delivered := policy.DecideResult(due, AttemptOutcome{ResponseStatus: 204}, start, fixedRandom(0.5))
	if delivered.Status != DeliveryDelivered || !delivered.Succeeded || delivered.DeliveredAt == nil || delivered.Attempts != 3 {
		t.Errorf("2xx: %+v", delivered)
	}

	failed := AttemptOutcome{ResponseStatus: 500, Err: errors.New("endpoint answered 500")}
	pending := policy.DecideResult(due, failed, start, fixedRandom(0.5))
	if pending.Status != DeliveryPending || pending.NextAttemptAt == nil || pending.NextAttemptAt.Sub(start) != 10*time.Minute {
		t.Errorf("5xx before expiry: %+v", pending)
	}
	if pending.Attempt.Error != "endpoint answered 500" || pending.Attempt.ResponseStatus != 500 {
		t.Errorf("attempt not recorded: %+v", pending.Attempt)
	}

	dead := policy.DecideResult(due, failed, start.Add(time.Hour), fixedRandom(0.5))
	if dead.Status != DeliveryDead || dead.NextAttemptAt != nil {
		t.Errorf("5xx at expiry: %+v", dead)
	}
}
