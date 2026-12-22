//go:build integration

package integration

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/kumi-blocks/libs/kumi-testkit/go/outagetest"

	"github.com/kumi-blocks/nagare/internal/webhooks/httpapi"
)

func TestTheIngestOutlivesAnOutageOfTheDatabase(t *testing.T) {
	const outage = 8 * time.Second
	tenant := newTenant()
	proxy, proxiedURL := outagetest.StartForURL(t, appURL)
	n := startNagareOn(t, proxiedURL)
	ep := newEndpoint(t)
	n.subscribe(tenant, ep, "kura.transaction.created.v1")
	n.startDispatch(tenant, ep)
	before := newTransactionEvent()
	publish(t, tenant, before)
	waitForAccepted(t, ep, []kuraEvent{before}, 20*time.Second)

	proxy.Cut()
	during := []kuraEvent{newTransactionEvent(), newTransactionEvent(), newTransactionEvent()}
	publish(t, tenant, during...)
	time.Sleep(outage)
	for _, e := range during {
		expectNotKept(t, e)
	}
	proxy.Restore()

	waitForAccepted(t, ep, during, 60*time.Second)
	checkAcceptedOnce(t, ep, during)
	checkAcceptedOnce(t, ep, []kuraEvent{before})
}

func TestAnAttemptIsRecordedWhateverTheEndpointAnswers(t *testing.T) {
	tenant := newTenant()
	n := startNagare(t)
	ep := newEndpoint(t)
	ep.setMode(modeGarbage)
	sub := n.subscribe(tenant, ep, "kura.transaction.created.v1")
	n.startDispatch(tenant, ep)
	event := newTransactionEvent()
	publish(t, tenant, event)
	var failed httpapi.Delivery
	waitFor(t, "a recorded attempt", 20*time.Second, func() bool {
		pending := n.listDeliveries(tenant, sub.Subscription.ID, "pending")
		if len(pending) == 1 {
			failed = pending[0]
		}
		return failed.Attempts > 0
	})
	if !strings.Contains(failed.LastError, "malformed MIME header") {
		t.Errorf("last error = %q", failed.LastError)
	}
	ep.setMode(modeUp)
	waitForAccepted(t, ep, []kuraEvent{event}, 20*time.Second)

	var detail httpapi.DeliveryDetail
	path := "/nagare/v1/subscriptions/" + sub.Subscription.ID + "/deliveries/" + failed.ID
	waitFor(t, "the delivery to end", 20*time.Second, func() bool {
		n.callJSON(tenant, http.MethodGet, path, nil, http.StatusOK, &detail)
		return detail.Delivery.Status == "delivered"
	})
	if sent := ep.countRequestsFor(event.id.String()); sent != len(detail.Attempts) {
		t.Errorf("%d requests, %d attempts recorded", sent, len(detail.Attempts))
	}
}
