//go:build integration

package integration

import (
	"log/slog"
	"net/http"
	"testing"
	"time"

	"github.com/kumi-blocks/libs/kumi-tenancy/go/registry"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"

	"github.com/kumi-blocks/nagare/internal/platform/bootstrap"
	"github.com/kumi-blocks/nagare/internal/webhooks/domain"
)

// turnNagare publishes the switch of the tenant with effect now, as the Kanri does 2 minutes ahead.
func turnNagare(tenant tenancy.Tenant, on bool) time.Time {
	now := time.Now().UTC()
	changeTenant(tenant, func(rec *registry.Record) {
		extension := rec.Extensions["nagare"]
		windows := append([]registry.Window(nil), extension.Windows...)
		if on {
			windows = append(windows, registry.Window{From: now})
		} else {
			windows[len(windows)-1].To = &now
		}
		extension.Windows = windows
		rec.Extensions["nagare"] = extension
	})
	return now
}

func startIdleCleanup(t *testing.T, n *nagare, tenant tenancy.Tenant) (stop func()) {
	t.Helper()
	loop, err := bootstrap.NewIdleCleanupLoop(n.jobs, n.registry, n.cfg, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	return n.runLoop(tenant, loop)
}

// passControlEvents publishes enough events of another tenant to reach every partition and waits for all of them, so the
// ingest has gone through what was published before.
func passControlEvents(t *testing.T, n *nagare, control tenancy.Tenant, round int) {
	t.Helper()
	const perRound = 10 * topicPartitions
	events := make([]kuraEvent, perRound)
	for i := range events {
		events[i] = newTransactionEvent()
	}
	publish(t, control, events...)
	waitForStream(t, n, control, round*perRound)
}

// TestTurningNagareOffStopsItAndTurningItOnAgainResendsNothing is the life of the switch (ADR 41 sections 4 and 5): off,
// the API refuses, an event opens no transaction and what was waiting ends as dead with the reason; on again, the same
// subscription receives the new events, and neither the dead ones nor those of the period off.
func TestTurningNagareOffStopsItAndTurningItOnAgainResendsNothing(t *testing.T) {
	tenant, control := newTenant(), newTenant()
	n := startNagare(t)
	ep := newEndpoint(t)
	ep.setMode(modeDown)
	sub := n.subscribe(tenant, ep, "kura.transaction.*")
	n.startDispatch(tenant, ep)
	waiting := newTransactionEvent()
	publish(t, tenant, waiting)
	waitFor(t, "a failed attempt", 20*time.Second, func() bool { return ep.countRequestsFor(waiting.id.String()) > 0 })

	off := turnNagare(tenant, false)
	time.Sleep(sendTimeout)
	requestsWhenOff := ep.countRequests()
	transactionsWhenOff := n.transactions.count(tenant)
	for _, path := range []string{"/nagare/v1/subscriptions", "/nagare/v1/event-types", streamPath} {
		expectProblem(t, "off, GET "+path, n.call(tenant, http.MethodGet, path, nil), http.StatusForbidden, "KUMI-0018")
	}
	stopIdle := startIdleCleanup(t, n, tenant)
	var status, reason string
	waitFor(t, "the waiting delivery ended", 20*time.Second, func() bool {
		queryAdmin(t, &status, "SELECT status FROM nagare_nagare.deliveries WHERE event_id = $1", waiting.id)
		return status == string(domain.DeliveryDead)
	})
	queryAdmin(t, &reason, "SELECT last_error FROM nagare_nagare.deliveries WHERE event_id = $1", waiting.id)
	if reason != domain.EndedByExtensionOff {
		t.Errorf("last_error = %q, want the reason", reason)
	}
	stopIdle()

	during := newTransactionEvent()
	publish(t, tenant, during)
	passControlEvents(t, n, control, 1)
	expectNotKept(t, during)
	if got := n.transactions.count(tenant); got != transactionsWhenOff {
		t.Errorf("%d transactions of the API and the ingest while off, want none", got-transactionsWhenOff)
	}
	if got := ep.countRequests(); got != requestsWhenOff {
		t.Errorf("%d webhooks sent while off, want none", got-requestsWhenOff)
	}

	ep.setMode(modeUp)
	on := turnNagare(tenant, true)
	late, due, after := newTransactionEvent(), newTransactionEvent(), newTransactionEvent()
	late.at, due.at = off.Add(on.Sub(off)/2), off.Add(-time.Millisecond)
	publish(t, tenant, late, due, after)
	waitForAccepted(t, ep, []kuraEvent{due, after}, 20*time.Second)
	passControlEvents(t, n, control, 2)
	expectNotKept(t, late)
	time.Sleep(500 * time.Millisecond)
	if ep.countAccepted(waiting.id.String()) != 0 || ep.countRequestsFor(during.id.String()) != 0 {
		t.Error("turning Nagare on again sent a dead delivery or an event of the period off")
	}
	if got := n.getSubscription(tenant, sub.Subscription.ID); got.Status != "active" || got.Version != sub.Subscription.Version {
		t.Errorf("subscription after off and on = %+v, want it as it was", got)
	}
}
