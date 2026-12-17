package domain

import (
	"slices"
	"testing"
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/ids"
)

func TestSubscriptionAuditKeepsOnlyTheHostOfTheEndpoint(t *testing.T) {
	now := time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)
	sub := NewSubscription(ids.NewV7(), "https://hooks.example.com:8443/in?token=abc", Filters{"kura.hold.*"}, "orders", now)
	record := NewSubscriptionAudit(AuditSubscriptionCreated, sub, now)
	if record.TargetType != AuditTargetSubscription || record.TargetID != sub.ID.String() || record.Version != 1 {
		t.Fatalf("record = %+v", record)
	}
	if record.Details["url_host"] != "hooks.example.com:8443" || record.Details["status"] != "active" {
		t.Errorf("details = %+v", record.Details)
	}
	if got := record.Details["event_types"].([]string); !slices.Equal(got, []string{"kura.hold.*"}) {
		t.Errorf("event types = %v", got)
	}
	for _, key := range []string{"url", "description", "secret"} {
		if _, ok := record.Details[key]; ok {
			t.Errorf("details carry %s", key)
		}
	}
}

func TestUpdatedAuditNamesTheChangedFields(t *testing.T) {
	now := time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)
	before := NewSubscription(ids.NewV7(), "https://a.example.com/in", Filters{"kura.*"}, "", now)
	paused := SubscriptionPaused
	after, _ := before.ApplyChange(SubscriptionChange{URL: new("https://b.example.com/in"), Status: &paused}, now)
	record := NewSubscriptionUpdatedAudit(before, after, now)
	if got := record.Details["changed_fields"].([]string); !slices.Equal(got, []string{"url", "status"}) {
		t.Errorf("changed = %v", got)
	}
	if record.Details["previous_status"] != "active" || record.Details["status"] != "paused" || record.Version != 2 {
		t.Errorf("record = %+v", record)
	}
}

func TestDisabledAuditCarriesTheReason(t *testing.T) {
	sub := NewSubscription(ids.NewV7(), "https://a.example.com/in", Filters{"kura.*"}, "", time.Now())
	if record := NewSubscriptionDisabledAudit(sub, DisabledEndpointGone, time.Now()); record.Reason != "endpoint_gone" || record.Action != AuditSubscriptionDisabled {
		t.Errorf("record = %+v", record)
	}
}
