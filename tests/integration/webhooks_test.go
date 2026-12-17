//go:build integration

package integration

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-events/go/consumer"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/kumi-blocks/nagare/internal/webhooks/domain"
	"github.com/kumi-blocks/nagare/internal/webhooks/eventsapi"
	"github.com/kumi-blocks/nagare/internal/webhooks/httpapi"
)

func TestEveryEventArrivesOnceThroughAnOutage(t *testing.T) {
	tenant := tenants.FindTenant(t, "tenant_a")
	n := startNagare(t)
	ep := newEndpoint(t)
	ep.setMode(modeDown)
	sub := n.subscribe(tenant, ep, "kura.transaction.*", "kura.hold.*")
	n.startDispatch(tenant, ep)

	events := make([]kuraEvent, 0, 20)
	for range 15 {
		events = append(events, newTransactionEvent())
	}
	for range 5 {
		events = append(events, newHoldEvent("kura.hold.expired.v1", "expired"))
	}
	unknown := kuraEvent{id: ids.NewV7(), eventType: "kura.transaction.archived.v1", payload: []byte(`{}`)}
	publish(t, tenant, append(events, unknown)...)
	publish(t, tenant, events[:5]...)

	waitFor(t, "failed attempts while the endpoint is down", 20*time.Second, func() bool { return ep.countRequests() >= 20 })
	ep.setMode(modeDrop)
	before := ep.countRequests()
	waitFor(t, "failed attempts while the endpoint drops connections", 20*time.Second, func() bool { return ep.countRequests() >= before+5 })
	var failures int
	queryAdmin(t, &failures, "SELECT consecutive_failures FROM tenant_a_nagare.subscriptions WHERE id = $1", sub.Subscription.ID)
	if failures < circuitThreshold {
		t.Fatalf("consecutive failures = %d, want the circuit open (>= %d)", failures, circuitThreshold)
	}

	ep.setMode(modeUp)
	waitForAccepted(t, ep, events, 30*time.Second)
	time.Sleep(time.Second)
	checkAcceptedOnce(t, ep, events)
	if len(ep.listAccepted()) != len(events) {
		t.Errorf("endpoint accepted %d distinct events, want %d", len(ep.listAccepted()), len(events))
	}
	if ep.countRequestsFor(unknown.id.String()) != 0 {
		t.Error("an event type outside the catalog was delivered")
	}
	if bad := ep.listBadSigned(); len(bad) > 0 {
		t.Errorf("%d requests failed signature verification: %v", len(bad), bad)
	}
	if peak := ep.maxSeen.Load(); peak > maxInFlight {
		t.Errorf("endpoint saw %d calls at once, want at most %d", peak, maxInFlight)
	}
	queryAdmin(t, &failures, "SELECT consecutive_failures FROM tenant_a_nagare.subscriptions WHERE id = $1", sub.Subscription.ID)
	if failures != 0 {
		t.Errorf("consecutive failures = %d after a success, want 0", failures)
	}

	delivered := n.listDeliveries(tenant, sub.Subscription.ID, "delivered")
	if len(delivered) != len(events) {
		t.Fatalf("delivered deliveries = %d, want %d", len(delivered), len(events))
	}
	var detail httpapi.DeliveryDetail
	n.callJSON(tenant, http.MethodGet, "/nagare/v1/subscriptions/"+sub.Subscription.ID+"/deliveries/"+delivered[0].ID, nil, http.StatusOK, &detail)
	checkAttemptHistory(t, detail)
}

func checkAttemptHistory(t *testing.T, detail httpapi.DeliveryDetail) {
	t.Helper()
	if len(detail.Attempts) < 2 || int(detail.Delivery.Attempts) != len(detail.Attempts) {
		t.Fatalf("attempts = %d recorded %d, want the failures and the success", detail.Delivery.Attempts, len(detail.Attempts))
	}
	last := detail.Attempts[len(detail.Attempts)-1]
	if last.ResponseStatus == nil || *last.ResponseStatus != http.StatusNoContent {
		t.Errorf("last attempt = %+v, want 204", last)
	}
	for i, a := range detail.Attempts {
		if int(a.Number) != i+1 {
			t.Errorf("attempt %d numbered %d", i+1, a.Number)
		}
	}
}

func waitForAccepted(t *testing.T, ep *endpoint, events []kuraEvent, timeout time.Duration) {
	t.Helper()
	waitFor(t, "every event accepted by the endpoint", timeout, func() bool {
		for _, e := range events {
			if ep.countAccepted(e.id.String()) == 0 {
				return false
			}
		}
		return true
	})
}

func checkAcceptedOnce(t *testing.T, ep *endpoint, events []kuraEvent) {
	t.Helper()
	for _, e := range events {
		if got := ep.countAccepted(e.id.String()); got != 1 {
			t.Errorf("event %s accepted %d times, want once", e.id, got)
		}
	}
}

func TestDeadDeliveriesComeBackWithRetryAndReplay(t *testing.T) {
	tenant := tenants.FindTenant(t, "tenant_b")
	n := startNagare(t)
	ep := newEndpoint(t)
	ep.setMode(modeDown)
	sub := n.subscribe(tenant, ep, "kura.hold.*")
	n.startDispatch(tenant, ep)
	n.startCleanup(tenant)
	events := []kuraEvent{
		newHoldEvent("kura.hold.expired.v1", "expired"),
		newHoldEvent("kura.hold.canceled.v1", "requested"),
		newHoldEvent("kura.hold.committed.v1", ""),
	}
	publish(t, tenant, events...)
	waitFor(t, "a first attempt of every event", 20*time.Second, func() bool {
		for _, e := range events {
			if ep.countRequestsFor(e.id.String()) == 0 {
				return false
			}
		}
		return true
	})
	execAdmin(t, "UPDATE tenant_b_nagare.deliveries SET expires_at = now() WHERE subscription_id = $1", sub.Subscription.ID)
	waitFor(t, "every delivery dead", 20*time.Second, func() bool { return len(n.listDeliveries(tenant, sub.Subscription.ID, "dead")) == len(events) })
	if pending := n.listDeliveries(tenant, sub.Subscription.ID, "pending"); len(pending) != 0 {
		t.Fatalf("pending deliveries = %d, want 0", len(pending))
	}
	ep.setMode(modeUp)

	dead := n.listDeliveries(tenant, sub.Subscription.ID, "dead")
	first := dead[0]
	retryPath := "/nagare/v1/subscriptions/" + sub.Subscription.ID + "/deliveries/" + first.ID + "/retry"
	n.callJSON(tenant, http.MethodPost, retryPath, nil, http.StatusAccepted, nil)
	waitFor(t, "the retried delivery", 20*time.Second, func() bool { return ep.countAccepted(first.EventID) == 1 })
	again := n.call(tenant, http.MethodPost, retryPath, nil)
	if again.status != http.StatusConflict || !strings.Contains(string(again.body), "NAGARE-0004") {
		t.Errorf("retry of a delivered delivery: %d %s, want 409 NAGARE-0004", again.status, again.body)
	}

	var replay httpapi.ReplayResult
	n.callJSON(tenant, http.MethodPost, "/nagare/v1/subscriptions/"+sub.Subscription.ID+"/replays",
		map[string]any{"since": time.Now().Add(-time.Hour), "until": time.Now().Add(time.Minute)}, http.StatusAccepted, &replay)
	if replay.Replayed != 2 {
		t.Fatalf("replayed = %d, want the 2 dead deliveries left", replay.Replayed)
	}
	waitForAccepted(t, ep, events, 20*time.Second)
	time.Sleep(500 * time.Millisecond)
	checkAcceptedOnce(t, ep, events)
	var detail httpapi.DeliveryDetail
	n.callJSON(tenant, http.MethodGet, "/nagare/v1/subscriptions/"+sub.Subscription.ID+"/deliveries/"+first.ID, nil, http.StatusOK, &detail)
	if detail.Delivery.Status != "delivered" || len(detail.Attempts) < 2 || detail.Attempts[len(detail.Attempts)-1].Number != int32(len(detail.Attempts)) {
		t.Errorf("retried delivery = %+v with %d attempts", detail.Delivery, len(detail.Attempts))
	}
}

func TestAWorkerKilledMidSendResendsWithTheSameWebhookID(t *testing.T) {
	tenant := tenants.FindTenant(t, "tenant_c")
	n := startNagare(t)
	ep := newEndpoint(t)
	ep.setMode(modeHang)
	sub := n.subscribe(tenant, ep, "kura.transaction.created.v1")
	stop := n.startDispatch(tenant, ep)
	event := newTransactionEvent()
	publish(t, tenant, event)
	waitFor(t, "the first call to hang", 20*time.Second, func() bool { return ep.countRequestsFor(event.id.String()) == 1 })

	stop()
	killedAt := time.Now()
	ep.setMode(modeUp)
	n.startDispatch(tenant, ep)
	waitFor(t, "the delivery resent by another worker", lease+10*time.Second, func() bool { return ep.countAccepted(event.id.String()) == 1 })
	if waited := time.Since(killedAt); waited < lease-time.Second {
		t.Errorf("resent after %v, before the %v lease ran out", waited, lease)
	}
	if got := ep.countRequestsFor(event.id.String()); got != 2 {
		t.Errorf("requests with webhook-id %s = %d, want 2", event.id, got)
	}
	delivered := n.listDeliveries(tenant, sub.Subscription.ID, "delivered")
	if len(delivered) != 1 || delivered[0].Attempts != 1 {
		t.Fatalf("deliveries = %+v, want one delivered with only the finished attempt", delivered)
	}
}

func TestSecretsAreEncryptedPerTenantAndRotate(t *testing.T) {
	tenant := tenants.FindTenant(t, "tenant_d")
	n := startNagare(t)
	ep := newEndpoint(t)
	sub := n.subscribe(tenant, ep, "kura.transaction.*")

	var ciphertext string
	queryAdmin(t, &ciphertext, "SELECT ciphertext FROM tenant_d_nagare.subscription_secrets WHERE subscription_id = $1", sub.Subscription.ID)
	if !strings.HasPrefix(ciphertext, "kk1.vault.") || strings.Contains(ciphertext, strings.TrimPrefix(sub.Secret, "whsec_")) {
		t.Fatalf("stored secret %q is not a transit ciphertext", ciphertext)
	}
	plain, err := n.cipher.Decrypt(context.Background(), tenant.ID, ciphertext)
	if err != nil || domain.Secret(plain).Format() != sub.Secret {
		t.Fatalf("decrypt with the owner tenant: %v", err)
	}
	if _, err = n.cipher.Decrypt(context.Background(), tenants.FindTenant(t, "tenant_a").ID, ciphertext); err == nil {
		t.Fatal("another tenant decrypted the secret")
	}

	var rotation httpapi.SecretRotation
	n.callJSON(tenant, http.MethodPost, "/nagare/v1/subscriptions/"+sub.Subscription.ID+"/secret/rotate", map[string]any{"overlap_seconds": 3600}, http.StatusOK, &rotation)
	next, err := domain.ParseSecret(rotation.Secret)
	if err != nil {
		t.Fatal(err)
	}
	ep.replaceSecrets(next)
	n.startDispatch(tenant, ep)
	event := newTransactionEvent()
	publish(t, tenant, event)
	waitFor(t, "an event signed with the new secret", 20*time.Second, func() bool { return ep.countAccepted(event.id.String()) == 1 })
	if bad := ep.listBadSigned(); len(bad) > 0 {
		t.Errorf("requests not signed with the new secret: %v", bad)
	}
}

func TestSubscriptionsRefuseUnsafeEndpointsAndUnknownTypes(t *testing.T) {
	tenant := tenants.FindTenant(t, "tenant_d")
	n := startNagare(t)
	cases := map[string]struct {
		body map[string]any
		code string
	}{
		"plain http":    {map[string]any{"url": "http://hooks.example.com/kumi", "event_types": []string{"kura.*"}}, "NAGARE-0001"},
		"private range": {map[string]any{"url": "https://10.0.0.1/kumi", "event_types": []string{"kura.*"}}, "NAGARE-0001"},
		"metadata ip":   {map[string]any{"url": "https://169.254.169.254/latest", "event_types": []string{"kura.*"}}, "NAGARE-0001"},
		"unknown type":  {map[string]any{"url": "https://127.0.0.1:8443/kumi", "event_types": []string{"kura.balance.*"}}, "NAGARE-0002"},
	}
	for name, c := range cases {
		resp := n.call(tenant, http.MethodPost, "/nagare/v1/subscriptions", c.body)
		if resp.status != http.StatusUnprocessableEntity || !strings.Contains(string(resp.body), c.code) {
			t.Errorf("%s: %d %s, want 422 %s", name, resp.status, resp.body, c.code)
		}
	}
}

func TestEventsThatCanNeverBeDeliveredGoToTheDeadLetterTopic(t *testing.T) {
	tenant := tenants.FindTenant(t, "tenant_d")
	n := startNagare(t)
	broken := kuraEvent{id: ids.NewV7(), eventType: "kura.transaction.created.v1", payload: []byte("not json")}
	publish(t, tenant, broken)

	client, err := kgo.NewClient(kgo.SeedBrokers(broker.Seeds...), kgo.ConsumeTopics(consumer.BuildDeadLetterTopic(eventsapi.ConsumerName+n.cfg.KafkaGroupSuffix)), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for {
		fetches := client.PollFetches(ctx)
		if ctx.Err() != nil {
			t.Fatal("the broken event did not reach the dead letter topic")
		}
		found := false
		fetches.EachRecord(func(r *kgo.Record) {
			for _, h := range r.Headers {
				if h.Key == "ce_id" && string(h.Value) == broken.id.String() {
					found = true
				}
			}
		})
		if found {
			return
		}
	}
}
