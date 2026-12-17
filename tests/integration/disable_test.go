//go:build integration

package integration

import (
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"

	"github.com/kumi-blocks/nagare/internal/webhooks/httpapi"
)

func (n *nagare) getSubscription(tenant tenancy.Tenant, id string) httpapi.Subscription {
	n.t.Helper()
	var sub httpapi.Subscription
	n.callJSON(tenant, http.MethodGet, "/nagare/v1/subscriptions/"+id, nil, http.StatusOK, &sub)
	return sub
}

func TestAnEndpointThatAnswersGoneIsDisabledAndTheTenantIsNotified(t *testing.T) {
	tenant := newTenant()
	n := startNagare(t)
	gone, watcher := newEndpoint(t), newEndpoint(t)
	gone.setMode(modeGone)
	sub := n.subscribe(tenant, gone, "kura.transaction.*")
	watching := n.subscribe(tenant, watcher, "nagare.*")
	n.startDispatch(tenant, gone)
	first := newTransactionEvent()
	publish(t, tenant, first)

	waitFor(t, "the subscription disabled", 20*time.Second, func() bool { return n.getSubscription(tenant, sub.Subscription.ID).Status == "disabled" })
	disabled := n.getSubscription(tenant, sub.Subscription.ID)
	if disabled.DisabledReason != "endpoint_gone" || disabled.DisabledAt == nil {
		t.Fatalf("disabled subscription = %+v", disabled)
	}
	if got := gone.countRequestsFor(first.id.String()); got != 1 {
		t.Errorf("the gone endpoint got %d requests, want only the one that answered 410", got)
	}
	checkSystemDisableAudited(t, n, tenant, sub.Subscription.ID, "endpoint_gone")

	checkDisabledNotice(t, n, tenant, sub.Subscription.ID, watcher, watching.Subscription.ID)

	second := newTransactionEvent()
	publish(t, tenant, second)
	waitForStream(t, n, tenant, 3)
	if got := len(n.listDeliveries(tenant, sub.Subscription.ID, "")); got != 1 {
		t.Errorf("the disabled subscription has %d deliveries, want no new one", got)
	}
	checkDisabledRefusesRecovery(t, n, tenant, sub.Subscription.ID, second)

	gone.setMode(modeUp)
	var reactivated httpapi.Subscription
	n.callJSON(tenant, http.MethodPatch, "/nagare/v1/subscriptions/"+sub.Subscription.ID, map[string]any{"status": "active"}, http.StatusOK, &reactivated)
	if reactivated.Status != "active" || reactivated.DisabledAt != nil || reactivated.DisabledReason != "" {
		t.Fatalf("reactivated = %+v", reactivated)
	}
	var failures int
	queryAdmin(t, &failures, "SELECT consecutive_failures FROM nagare_nagare.subscriptions WHERE id = $1", sub.Subscription.ID)
	if failures != 0 {
		t.Errorf("consecutive failures = %d after reactivation, want 0", failures)
	}
	var recovered httpapi.RecoverResult
	n.callJSON(tenant, http.MethodPost, "/nagare/v1/subscriptions/"+sub.Subscription.ID+"/recover", map[string]any{"since": time.Now().Add(-time.Hour)},
		http.StatusAccepted, &recovered)
	if recovered.Recovered != 1 {
		t.Fatalf("recovered = %+v, want the transaction missed while disabled; the first one is still pending", recovered)
	}
	waitForAccepted(t, gone, []kuraEvent{first, second}, 20*time.Second)
}

// checkDisabledNotice wants nagare.subscription.disabled.v1 on the stream and delivered, signed, to the watcher.
func checkDisabledNotice(t *testing.T, n *nagare, tenant tenancy.Tenant, disabledID string, watcher *endpoint, watcherID string) {
	t.Helper()
	var notice httpapi.StreamEvent
	waitFor(t, "the notice on the stream", 20*time.Second, func() bool {
		page := n.readEvents(tenant, url.Values{"types": {"nagare.*"}})
		if len(page.Data) == 0 {
			return false
		}
		notice = page.Data[0]
		return true
	})
	if notice.Type != "nagare.subscription.disabled.v1" || notice.Subject != disabledID || notice.Data["id"] != disabledID ||
		notice.Data["status"] != "disabled" || notice.Data["disabled_reason"] != "endpoint_gone" {
		t.Fatalf("notice = %+v", notice)
	}
	waitFor(t, "the notice delivered to the other subscription", 20*time.Second, func() bool { return watcher.countAccepted(notice.ID) == 1 })
	if bad := watcher.listBadSigned(); len(bad) > 0 {
		t.Errorf("notice failed signature verification: %v", bad)
	}
	if got := len(n.listDeliveries(tenant, watcherID, "")); got != 1 {
		t.Errorf("the watcher has %d deliveries, want only the notice", got)
	}
}

// checkDisabledRefusesRecovery wants recover and redeliver refused, and status disabled not settable by the client.
func checkDisabledRefusesRecovery(t *testing.T, n *nagare, tenant tenancy.Tenant, subscriptionID string, event kuraEvent) {
	t.Helper()
	if got := len(n.listDeliveries(tenant, subscriptionID, "")); got != 1 {
		t.Errorf("the disabled subscription has %d deliveries, want no new one", got)
	}
	since := map[string]any{"since": time.Now().Add(-time.Hour)}
	if resp := n.call(tenant, http.MethodPost, "/nagare/v1/subscriptions/"+subscriptionID+"/recover", since); resp.status != http.StatusConflict ||
		!strings.Contains(string(resp.body), "NAGARE-0006") {
		t.Errorf("recover of a disabled subscription: %d %s, want 409 NAGARE-0006", resp.status, resp.body)
	}
	redeliver := n.call(tenant, http.MethodPost, streamPath+"/"+event.id.String()+"/redeliver", map[string]any{"subscription_id": subscriptionID})
	if redeliver.status != http.StatusConflict || !strings.Contains(string(redeliver.body), "NAGARE-0006") {
		t.Errorf("redeliver to a disabled subscription: %d %s, want 409 NAGARE-0006", redeliver.status, redeliver.body)
	}
	if resp := n.call(tenant, http.MethodPatch, "/nagare/v1/subscriptions/"+subscriptionID, map[string]any{"status": "disabled"}); resp.status != http.StatusBadRequest {
		t.Errorf("PATCH status disabled: %d, want 400", resp.status)
	}
}

func TestFiveDaysOfFailuresDisableTheSubscriptionAndSilenceRestartsTheCount(t *testing.T) {
	tenant := newTenant()
	n := startNagare(t)
	ep := newEndpoint(t)
	ep.setMode(modeDown)
	sub := n.subscribe(tenant, ep, "kura.transaction.*")
	n.startDispatch(tenant, ep)
	event := newTransactionEvent()
	publish(t, tenant, event)
	waitFor(t, "a failed attempt recorded", 20*time.Second, func() bool {
		var failures int
		queryAdmin(t, &failures, "SELECT consecutive_failures FROM nagare_nagare.subscriptions WHERE id = $1", sub.Subscription.ID)
		return failures >= 1
	})

	execAdmin(t, `UPDATE nagare_nagare.subscriptions
		SET failing_since = now() - interval '6 days', last_failure_at = now() - interval '25 hours' WHERE id = $1`, sub.Subscription.ID)
	before := ep.countRequestsFor(event.id.String())
	waitFor(t, "a failure after the silence", 20*time.Second, func() bool { return ep.countRequestsFor(event.id.String()) > before })
	time.Sleep(200 * time.Millisecond)
	var restarted bool
	queryAdmin(t, &restarted, "SELECT failing_since > now() - interval '1 minute' FROM nagare_nagare.subscriptions WHERE id = $1", sub.Subscription.ID)
	if status := n.getSubscription(tenant, sub.Subscription.ID).Status; status != "active" || !restarted {
		t.Fatalf("after 25 h of silence: status %s, streak restarted %v; want active with a new streak", status, restarted)
	}

	execAdmin(t, `UPDATE nagare_nagare.subscriptions
		SET failing_since = now() - interval '5 days 1 minute', last_failure_at = now() WHERE id = $1`, sub.Subscription.ID)
	waitFor(t, "the subscription disabled", 20*time.Second, func() bool { return n.getSubscription(tenant, sub.Subscription.ID).Status == "disabled" })
	if reason := n.getSubscription(tenant, sub.Subscription.ID).DisabledReason; reason != "failing" {
		t.Errorf("disabled_reason = %q, want failing", reason)
	}
	page := n.readEvents(tenant, url.Values{"types": {"nagare.subscription.disabled.v1"}})
	if len(page.Data) != 1 || page.Data[0].Data["disabled_reason"] != "failing" {
		t.Errorf("notices = %+v, want one with reason failing", page.Data)
	}
}
