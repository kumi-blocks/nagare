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

const streamPath = "/nagare/v1/events"

func (n *nagare) readEvents(tenant tenancy.Tenant, params url.Values) httpapi.EventPage {
	n.t.Helper()
	var page httpapi.EventPage
	n.callJSON(tenant, http.MethodGet, streamPath+"?"+params.Encode(), nil, http.StatusOK, &page)
	return page
}

// readAll follows next_cursor from the start until a page is empty and returns the events and the last cursor.
func (n *nagare) readAll(tenant tenancy.Tenant, params url.Values) ([]httpapi.StreamEvent, string) {
	n.t.Helper()
	var (
		all    []httpapi.StreamEvent
		cursor string
	)
	for {
		query := url.Values{"limit": {"2"}}
		for k, v := range params {
			query[k] = v
		}
		if cursor != "" {
			query.Set("cursor", cursor)
		}
		page := n.readEvents(tenant, query)
		if page.NextCursor == "" {
			n.t.Fatal("a page came without next_cursor")
		}
		cursor = page.NextCursor
		all = append(all, page.Data...)
		if len(page.Data) == 0 {
			return all, cursor
		}
	}
}

func waitForStream(t *testing.T, n *nagare, tenant tenancy.Tenant, want int) []httpapi.StreamEvent {
	t.Helper()
	var events []httpapi.StreamEvent
	waitFor(t, "the events on the stream", 20*time.Second, func() bool {
		events, _ = n.readAll(tenant, nil)
		return len(events) >= want
	})
	return events
}

func TestTheStreamIsReadByCursorInArrivalOrder(t *testing.T) {
	tenant := tenants.FindTenant(t, "tenant_g")
	n := startNagare(t)
	events := []kuraEvent{newTransactionEvent(), newHoldEvent("kura.hold.created.v1", ""), newTransactionEvent(),
		newHoldEvent("kura.hold.expired.v1", "expired"), newTransactionEvent()}
	publish(t, tenant, events...)
	publish(t, tenant, events[:2]...)

	checkStreamOrder(t, waitForStream(t, n, tenant, len(events)), events)
	holds, _ := n.readAll(tenant, url.Values{"types": {"kura.hold.*"}})
	if len(holds) != 2 || !strings.HasPrefix(holds[0].Type, "kura.hold.") || !strings.HasPrefix(holds[1].Type, "kura.hold.") {
		t.Errorf("types=kura.hold.* read %d events: %+v", len(holds), holds)
	}

	_, end := n.readAll(tenant, nil)
	empty := n.readEvents(tenant, url.Values{"cursor": {end}})
	if len(empty.Data) != 0 || empty.HasMore || empty.NextCursor == "" {
		t.Fatalf("read at the end = %+v, want an empty page with a cursor", empty)
	}
	checkLongPoll(t, n, tenant, end, int64(len(events)+1))
	other := n.call(tenant, http.MethodGet, streamPath+"?types=kura.hold.*&cursor="+url.QueryEscape(end), nil)
	if other.status != http.StatusBadRequest || !strings.Contains(string(other.body), "KUMI-0011") {
		t.Errorf("cursor reused with other types: %d %s, want 400 KUMI-0011", other.status, other.body)
	}
	var one httpapi.StreamEvent
	n.callJSON(tenant, http.MethodGet, streamPath+"/"+events[0].id.String(), nil, http.StatusOK, &one)
	if one.ID != events[0].id.String() || one.Type != events[0].eventType {
		t.Errorf("GET event = %+v", one)
	}
	noScope := n.callWith(n.router, tenant, http.MethodGet, streamPath, nil, "nagare:deliveries:read")
	if noScope.status != http.StatusForbidden {
		t.Errorf("read without nagare:events:read: %d, want 403", noScope.status)
	}
}

// checkStreamOrder wants every event once, numbered 1, 2, 3... in the order the stream returns them.
func checkStreamOrder(t *testing.T, read []httpapi.StreamEvent, events []kuraEvent) {
	t.Helper()
	if len(read) != len(events) {
		t.Fatalf("stream has %d events, want %d once each", len(read), len(events))
	}
	seen := map[string]bool{}
	for i, e := range read {
		if e.Seq != int64(i+1) {
			t.Errorf("event %d has seq %d, want %d: the seq has a gap or is out of order", i, e.Seq, i+1)
		}
		seen[e.ID] = true
		if e.SpecVersion != "1.0" || e.Data["id"] != e.ID {
			t.Errorf("event %+v is not the CloudEvent the webhook sends", e)
		}
	}
	for _, e := range events {
		if !seen[e.id.String()] {
			t.Errorf("event %s missing from the stream", e.id)
		}
	}
}

// checkLongPoll holds a read at the end of the stream open while an event is published a second later.
func checkLongPoll(t *testing.T, n *nagare, tenant tenancy.Tenant, end string, wantSeq int64) {
	t.Helper()
	late := newTransactionEvent()
	go func() {
		time.Sleep(time.Second)
		publish(t, tenant, late)
	}()
	started := time.Now()
	waited := n.readEvents(tenant, url.Values{"cursor": {end}, "wait": {"15"}})
	if len(waited.Data) != 1 || waited.Data[0].ID != late.id.String() || waited.Data[0].Seq != wantSeq {
		t.Fatalf("long poll = %+v after %v, want the late event", waited, time.Since(started))
	}
}

func TestTheRetentionExpiresOldCursorsAndHidesOldEvents(t *testing.T) {
	tenant := tenants.FindTenant(t, "tenant_k")
	n := startNagare(t)
	events := []kuraEvent{newTransactionEvent(), newTransactionEvent(), newTransactionEvent()}
	for i, e := range events {
		publish(t, tenant, e)
		waitForStream(t, n, tenant, i+1)
	}
	read := waitForStream(t, n, tenant, len(events))
	first := n.readEvents(tenant, url.Values{"limit": {"1"}})
	if len(first.Data) != 1 || first.Data[0].ID != read[0].ID {
		t.Fatalf("first page = %+v", first)
	}

	execAdmin(t, "UPDATE tenant_k_nagare.events SET received_at = now() - interval '31 days' WHERE seq <= 2")
	expired := n.call(tenant, http.MethodGet, streamPath+"?cursor="+url.QueryEscape(first.NextCursor), nil)
	if expired.status != http.StatusGone || !strings.Contains(string(expired.body), "NAGARE-0005") {
		t.Fatalf("cursor behind the retention: %d %s, want 410 NAGARE-0005", expired.status, expired.body)
	}
	if resp := n.call(tenant, http.MethodGet, streamPath+"/"+read[0].ID, nil); resp.status != http.StatusNotFound {
		t.Errorf("GET of an event past the retention: %d, want 404", resp.status)
	}
	restart, end := n.readAll(tenant, nil)
	if len(restart) != 1 || restart[0].ID != read[2].ID {
		t.Fatalf("read without cursor = %+v, want only the retained event", restart)
	}

	n.startCleanup(tenant)
	waitFor(t, "the purge of the old events", 20*time.Second, func() bool {
		var left int
		queryAdmin(t, &left, "SELECT count(*) FROM tenant_k_nagare.events")
		return left == 1
	})
	if page := n.readEvents(tenant, url.Values{"cursor": {end}}); len(page.Data) != 0 {
		t.Errorf("a cursor at the end read %+v after the purge", page.Data)
	}
	if resp := n.call(tenant, http.MethodGet, streamPath+"?cursor="+url.QueryEscape(first.NextCursor), nil); resp.status != http.StatusGone {
		t.Errorf("expired cursor after the purge: %d, want 410", resp.status)
	}
	sub := n.subscribe(tenant, newEndpoint(t), "kura.*")
	resp := n.call(tenant, http.MethodPost, "/nagare/v1/subscriptions/"+sub.Subscription.ID+"/recover", map[string]any{"since": time.Now().Add(-31 * 24 * time.Hour)})
	if resp.status != http.StatusBadRequest || !strings.Contains(string(resp.body), "body.since") {
		t.Errorf("recover past the retention: %d %s, want 400 on body.since", resp.status, resp.body)
	}
}

func TestRecoverAndRedeliverSendAgainWithTheSameWebhookID(t *testing.T) {
	tenant := tenants.FindTenant(t, "tenant_j")
	n := startNagare(t)
	ep := newEndpoint(t)
	sub := n.subscribe(tenant, ep, "kura.hold.*")
	stop := n.startDispatch(tenant, ep)
	holds := make([]kuraEvent, 0, 4)
	holds = append(holds, newHoldEvent("kura.hold.created.v1", ""), newHoldEvent("kura.hold.committed.v1", ""), newHoldEvent("kura.hold.expired.v1", "expired"))
	transaction := newTransactionEvent()
	publish(t, tenant, append(holds, transaction)...)
	waitForAccepted(t, ep, holds, 20*time.Second)
	waitForStream(t, n, tenant, len(holds)+1)
	waitFor(t, "every hold recorded as delivered", 20*time.Second, func() bool {
		return len(n.listDeliveries(tenant, sub.Subscription.ID, "delivered")) == len(holds)
	})
	stop()

	var redelivered httpapi.Delivery
	n.callJSON(tenant, http.MethodPost, streamPath+"/"+holds[0].id.String()+"/redeliver", map[string]any{"subscription_id": sub.Subscription.ID}, http.StatusAccepted, &redelivered)
	if redelivered.Status != "pending" || redelivered.EventID != holds[0].id.String() || redelivered.Attempts != 0 {
		t.Fatalf("redelivered = %+v", redelivered)
	}
	wrongType := n.call(tenant, http.MethodPost, streamPath+"/"+transaction.id.String()+"/redeliver", map[string]any{"subscription_id": sub.Subscription.ID})
	if wrongType.status != http.StatusUnprocessableEntity || !strings.Contains(string(wrongType.body), "NAGARE-0007") {
		t.Errorf("redeliver of a type the subscription does not receive: %d %s", wrongType.status, wrongType.body)
	}

	recoverPath := "/nagare/v1/subscriptions/" + sub.Subscription.ID + "/recover"
	since := map[string]any{"since": time.Now().Add(-time.Hour)}
	var recovered httpapi.RecoverResult
	n.callJSON(tenant, http.MethodPost, recoverPath, since, http.StatusAccepted, &recovered)
	if recovered.Recovered != 2 || recovered.HasMore {
		t.Fatalf("recovered = %+v, want the 2 delivered holds (the third is already pending)", recovered)
	}
	n.callJSON(tenant, http.MethodPost, recoverPath, since, http.StatusAccepted, &recovered)
	if recovered.Recovered != 0 {
		t.Fatalf("second recover = %+v, want 0: everything is pending", recovered)
	}

	n.startDispatch(tenant, ep)
	checkAcceptedTimes(t, ep, holds, 2)
	if ep.countRequestsFor(transaction.id.String()) != 0 {
		t.Error("recover sent a type the subscription does not receive")
	}
	if bad := ep.listBadSigned(); len(bad) > 0 {
		t.Errorf("requests failed signature verification: %v", bad)
	}
	var detail httpapi.DeliveryDetail
	n.callJSON(tenant, http.MethodGet, "/nagare/v1/subscriptions/"+sub.Subscription.ID+"/deliveries/"+redelivered.ID, nil, http.StatusOK, &detail)
	if detail.Delivery.Status != "delivered" || len(detail.Attempts) != 2 {
		t.Errorf("redelivered delivery = %+v with %d attempts, want delivered with both attempts kept", detail.Delivery, len(detail.Attempts))
	}
}

// checkAcceptedTimes waits until the endpoint accepted each event times times, then checks it got no more.
func checkAcceptedTimes(t *testing.T, ep *endpoint, events []kuraEvent, times int) {
	t.Helper()
	waitFor(t, "every event accepted again", 20*time.Second, func() bool {
		for _, e := range events {
			if ep.countAccepted(e.id.String()) < times {
				return false
			}
		}
		return true
	})
	time.Sleep(500 * time.Millisecond)
	for _, e := range events {
		if got := ep.countAccepted(e.id.String()); got != times {
			t.Errorf("event %s accepted %d times, want %d with the same webhook-id", e.id, got, times)
		}
	}
}

func TestAnotherTenantCannotReadRecoverOrRedeliver(t *testing.T) {
	owner, intruder := tenants.FindTenant(t, "tenant_j"), tenants.FindTenant(t, "tenant_g")
	n := startNagare(t)
	ep := newEndpoint(t)
	ownerSub := n.subscribe(owner, ep, "kura.transaction.*")
	intruderSub := n.subscribe(intruder, newEndpoint(t), "kura.transaction.*")
	event := newTransactionEvent()
	publish(t, owner, event)
	var ownerEvents []httpapi.StreamEvent
	waitFor(t, "the owner's event on the stream", 20*time.Second, func() bool {
		ownerEvents, _ = n.readAll(owner, nil)
		for _, e := range ownerEvents {
			if e.ID == event.id.String() {
				return true
			}
		}
		return false
	})
	_, ownerCursor := n.readAll(owner, nil)

	intruderEvents, _ := n.readAll(intruder, nil)
	for _, e := range intruderEvents {
		if e.ID == event.id.String() {
			t.Fatal("another tenant read the event on its stream")
		}
	}
	checks := map[string]struct {
		method, path string
		body         any
		status       int
		code         string
	}{
		"get the event":        {http.MethodGet, streamPath + "/" + event.id.String(), nil, http.StatusNotFound, "KUMI-0005"},
		"use the cursor":       {http.MethodGet, streamPath + "?cursor=" + url.QueryEscape(ownerCursor), nil, http.StatusBadRequest, "KUMI-0011"},
		"redeliver to its own": {http.MethodPost, streamPath + "/" + event.id.String() + "/redeliver", map[string]any{"subscription_id": intruderSub.Subscription.ID}, http.StatusNotFound, "KUMI-0005"},
		"redeliver to owner's": {http.MethodPost, streamPath + "/" + event.id.String() + "/redeliver", map[string]any{"subscription_id": ownerSub.Subscription.ID}, http.StatusNotFound, "KUMI-0005"},
		"recover owner's sub":  {http.MethodPost, "/nagare/v1/subscriptions/" + ownerSub.Subscription.ID + "/recover", map[string]any{"since": time.Now().Add(-time.Hour)}, http.StatusNotFound, "KUMI-0005"},
	}
	for name, c := range checks {
		resp := n.call(intruder, c.method, c.path, c.body)
		if resp.status != c.status || !strings.Contains(string(resp.body), c.code) {
			t.Errorf("%s: %d %s, want %d %s", name, resp.status, resp.body, c.status, c.code)
		}
	}
	var deliveries int
	queryAdmin(t, &deliveries, "SELECT count(*) FROM tenant_g_nagare.deliveries WHERE event_id = $1", event.id)
	if deliveries != 0 {
		t.Errorf("the intruder's schema has %d deliveries of the owner's event", deliveries)
	}
}
