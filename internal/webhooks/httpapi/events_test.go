package httpapi

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/errs"
	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-core/go/page"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"

	"github.com/kumi-blocks/nagare/internal/webhooks/domain"
)

func withTenant(id ids.UUID) context.Context {
	return tenancy.WithTenant(context.Background(), tenancy.Tenant{ID: id})
}

func TestStreamCursorIsBoundToTheTenantAndTheTypes(t *testing.T) {
	tenantA, tenantB := ids.NewV7(), ids.NewV7()
	holds := domain.Filters{"kura.hold.*"}
	hashA, err := hashStreamFilters(withTenant(tenantA), holds)
	if err != nil {
		t.Fatal(err)
	}
	raw := page.EncodeCursor(page.Cursor{Key: "42", ID: ids.NewV7()}, hashA)
	cursor, err := decodeStreamCursor(raw, hashA)
	if err != nil || cursor.seq != 42 {
		t.Fatalf("cursor = %+v, %v", cursor, err)
	}
	hashB, _ := hashStreamFilters(withTenant(tenantB), holds)
	if _, err = decodeStreamCursor(raw, hashB); !errs.HasCode(err, errs.InvalidCursor) {
		t.Errorf("cursor of another tenant: %v", err)
	}
	hashOther, _ := hashStreamFilters(withTenant(tenantA), domain.Filters{"kura.*"})
	if _, err = decodeStreamCursor(raw, hashOther); !errs.HasCode(err, errs.InvalidCursor) {
		t.Errorf("cursor of other types: %v", err)
	}
	for _, key := range []string{"x", "-1"} {
		if _, err = decodeStreamCursor(page.EncodeCursor(page.Cursor{Key: key, ID: ids.NewV7()}, hashA), hashA); !errs.HasCode(err, errs.InvalidCursor) {
			t.Errorf("seq %q: %v", key, err)
		}
	}
	if _, err = hashStreamFilters(context.Background(), holds); err == nil {
		t.Error("a cursor was hashed without a tenant")
	}
}

func TestDisabledNoticeDataIsTheSubscriptionTheAPIAnswers(t *testing.T) {
	now := time.Now()
	sub := domain.NewSubscription(ids.NewV7(), "https://hooks.example.com", domain.Filters{"kura.*"}, "orders", now.Add(-time.Hour))
	sub.Status, sub.DisabledAt, sub.DisabledReason = domain.SubscriptionDisabled, &now, domain.DisabledEndpointGone
	fromAPI, err := json.Marshal(toSubscription(sub))
	if err != nil {
		t.Fatal(err)
	}
	event, err := domain.NewSubscriptionDisabledEvent(ids.NewV7(), sub)
	if err != nil {
		t.Fatal(err)
	}
	if string(fromAPI) != string(event.Data) {
		t.Fatalf("event data %s\nAPI answer %s", event.Data, fromAPI)
	}
}

func TestStreamEventKeepsLargeNumbersExact(t *testing.T) {
	event := domain.Event{ID: ids.NewV7(), Seq: 7, Type: "kura.transaction.created.v1", Source: "/kura", Time: time.Now(),
		Data: []byte(`{"amount":12345678901234567890,"id":"t1"}`)}
	out, err := toStreamEvent(event)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(out.Data)
	if err != nil || string(raw) != `{"amount":12345678901234567890,"id":"t1"}` {
		t.Fatalf("data = %s, %v", raw, err)
	}
	if out.Seq != 7 || out.SpecVersion != "1.0" || out.ID != event.ID.String() {
		t.Fatalf("event = %+v", out)
	}
}
