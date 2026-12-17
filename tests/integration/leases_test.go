//go:build integration

package integration

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"

	"github.com/kumi-blocks/nagare/internal/webhooks/adapters/postgres"
	"github.com/kumi-blocks/nagare/internal/webhooks/domain"
	"github.com/kumi-blocks/nagare/internal/webhooks/httpapi"
)

func TestADeliveryBeingSentIsNeitherRetriedNorOverwrittenByAStaleWorker(t *testing.T) {
	tenant := tenants.FindTenant(t, "tenant_e")
	n := startNagare(t)
	ep := newEndpoint(t)
	ep.setMode(modeHang)
	sub := n.subscribe(tenant, ep, "kura.transaction.created.v1")
	n.startDispatch(tenant, ep)
	event := newTransactionEvent()
	publish(t, tenant, event)
	waitFor(t, "the send to hang", 20*time.Second, func() bool { return ep.countRequestsFor(event.id.String()) == 1 })

	pending := n.listDeliveries(tenant, sub.Subscription.ID, "pending")
	if len(pending) != 1 {
		t.Fatalf("pending deliveries = %d, want 1", len(pending))
	}
	retryPath := "/nagare/v1/subscriptions/" + sub.Subscription.ID + "/deliveries/" + pending[0].ID + "/retry"
	retry := n.call(tenant, http.MethodPost, retryPath, nil)
	if retry.status != http.StatusConflict || !strings.Contains(string(retry.body), "NAGARE-0004") {
		t.Errorf("retry while the send is in flight: %d %s, want 409 NAGARE-0004", retry.status, retry.body)
	}

	deliveryID, err := ids.Parse(pending[0].ID)
	if err != nil {
		t.Fatal(err)
	}
	store := postgres.NewStore(n.db)
	stale := domain.AttemptResult{
		DeliveryID:  deliveryID,
		Attempts:    1,
		Attempt:     domain.Attempt{AttemptedAt: time.Now(), ResponseStatus: http.StatusNoContent},
		Status:      domain.DeliveryDelivered,
		LeasedUntil: time.Now().Add(-time.Minute),
	}
	recorded, err := store.RecordAttempt(tenancy.WithTenant(context.Background(), tenant), stale)
	if err != nil {
		t.Fatal(err)
	}
	if recorded {
		t.Error("an attempt under an old lease overwrote the delivery")
	}
	if again := n.listDeliveries(tenant, sub.Subscription.ID, "pending"); len(again) != 1 || again[0].Attempts != 0 {
		t.Errorf("deliveries after the stale attempt = %+v, want the same pending one", again)
	}
}

func TestASecretNagareCannotDecryptBacksOffWithoutBlamingTheEndpoint(t *testing.T) {
	tenant := tenants.FindTenant(t, "tenant_e")
	n := startNagare(t)
	ep := newEndpoint(t)
	sub := n.subscribe(tenant, ep, "kura.hold.expired.v1")
	execAdmin(t, "UPDATE tenant_e_nagare.subscription_secrets SET ciphertext = 'kk1.vault.broken' WHERE subscription_id = $1",
		sub.Subscription.ID)
	n.startDispatch(tenant, ep)
	publish(t, tenant, newHoldEvent("kura.hold.expired.v1", "expired"))

	var deliveries []httpapi.Delivery
	waitFor(t, "a recorded attempt", 20*time.Second, func() bool {
		deliveries = n.listDeliveries(tenant, sub.Subscription.ID, "")
		return len(deliveries) == 1 && deliveries[0].Attempts >= 1
	})
	d := deliveries[0]
	if d.Status != "pending" || !strings.Contains(d.LastError, "signing secret unavailable") {
		t.Errorf("delivery = %+v, want pending with the secret error", d)
	}
	if ep.countRequests() != 0 {
		t.Errorf("endpoint got %d requests without a signature", ep.countRequests())
	}
	var failures int
	queryAdmin(t, &failures, "SELECT consecutive_failures FROM tenant_e_nagare.subscriptions WHERE id = $1", sub.Subscription.ID)
	if failures != 0 {
		t.Errorf("consecutive failures = %d, want 0: the endpoint was never called", failures)
	}
}
