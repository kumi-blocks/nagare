package domain

import (
	"encoding/json"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/ids"
)

func TestDecideDisableOnGoneAndAfterFiveDaysOfFailures(t *testing.T) {
	policy := DefaultDisablePolicy()
	now := time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)
	cases := map[string]struct {
		outcome      AttemptOutcome
		failingSince time.Time
		reason       DisabledReason
		disabled     bool
	}{
		"410 on the first failure":  {AttemptOutcome{ResponseStatus: http.StatusGone}, now, DisabledEndpointGone, true},
		"500 for five days":         {AttemptOutcome{ResponseStatus: http.StatusInternalServerError}, now.Add(-5 * 24 * time.Hour), DisabledFailing, true},
		"timeout for five days":     {AttemptOutcome{Err: errors.New("timeout")}, now.Add(-5*24*time.Hour - time.Minute), DisabledFailing, true},
		"500 for four days":         {AttemptOutcome{ResponseStatus: http.StatusInternalServerError}, now.Add(-4 * 24 * time.Hour), "", false},
		"no streak":                 {AttemptOutcome{ResponseStatus: http.StatusServiceUnavailable}, time.Time{}, "", false},
		"410 as the sender reports": {AttemptOutcome{ResponseStatus: http.StatusGone, Err: errors.New("endpoint answered 410")}, now, DisabledEndpointGone, true},
	}
	for name, c := range cases {
		reason, disabled := policy.DecideDisable(c.outcome, EndpointFailure{ConsecutiveFailures: 3, FailingSince: c.failingSince}, now)
		if reason != c.reason || disabled != c.disabled {
			t.Errorf("%s: got %q %v, want %q %v", name, reason, disabled, c.reason, c.disabled)
		}
	}
}

func TestSubscriptionDisabledEventCarriesTheSubscription(t *testing.T) {
	now := time.Date(2026, 12, 17, 12, 0, 0, 123456789, time.UTC)
	sub := NewSubscription(ids.NewV7(), "https://hooks.example.com", Filters{"kura.*"}, "", now.Add(-time.Hour))
	sub.Status, sub.DisabledAt, sub.DisabledReason = SubscriptionDisabled, &now, DisabledFailing
	event, err := NewSubscriptionDisabledEvent(ids.NewV7(), sub)
	if err != nil {
		t.Fatal(err)
	}
	if event.Type != SubscriptionDisabledType || event.Subject != sub.ID.String() || !event.Time.Equal(now) || event.Source != "/nagare" {
		t.Fatalf("event = %+v", event)
	}
	var data SubscriptionResource
	if err := json.Unmarshal(event.Data, &data); err != nil {
		t.Fatal(err)
	}
	if data.ID != sub.ID.String() || data.Status != "disabled" || data.DisabledReason != "failing" || data.DisabledAt == nil {
		t.Fatalf("data = %+v", data)
	}
}

func TestDisabledSubscriptionReceivesNothingAndLeavesDisabledOnChange(t *testing.T) {
	now := time.Now()
	sub := NewSubscription(ids.NewV7(), "https://hooks.example.com", Filters{"kura.*"}, "", now.Add(-time.Hour))
	sub.Status, sub.DisabledAt, sub.DisabledReason = SubscriptionDisabled, &now, DisabledEndpointGone
	if sub.Receives("kura.hold.created.v1", now) {
		t.Fatal("a disabled subscription received an event")
	}
	active := SubscriptionActive
	next, changed := sub.ApplyChange(SubscriptionChange{Status: &active}, now)
	if !changed || next.Status != SubscriptionActive || next.DisabledAt != nil || next.DisabledReason != "" || next.Version != sub.Version+1 {
		t.Fatalf("reactivated = %+v, changed %v", next, changed)
	}
	if !next.Receives("kura.hold.created.v1", now) {
		t.Fatal("the reactivated subscription receives nothing")
	}
}
