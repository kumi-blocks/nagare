//go:build integration

package integration

import (
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/kumi-blocks/libs/kumi-tenancy/go/registry"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"
	"github.com/kumi-blocks/libs/kumi-testkit/go/tenanttest"

	"github.com/kumi-blocks/nagare/internal/webhooks/httpapi"
)

// TestSubscribingNeedsTheProductContracted applies ADR 08 section 8 and ADR 25: a tenant without kura neither sees nor
// subscribes to kura types, and a kura event of its own is not kept.
func TestSubscribingNeedsTheProductContracted(t *testing.T) {
	tenant := tenants.AddTenantWith(tenanttest.NewTenant(), "kiroku")
	control := newTenant()
	n := startNagare(t)

	var listed httpapi.EventTypeList
	n.callJSON(tenant, http.MethodGet, "/nagare/v1/event-types", nil, http.StatusOK, &listed)
	types := make([]string, 0, len(listed.Data))
	for _, e := range listed.Data {
		types = append(types, e.Type)
	}
	if slices.ContainsFunc(types, func(t string) bool { return strings.HasPrefix(t, "kura.") }) ||
		!slices.Contains(types, "kiroku.entry.recorded.v1") || !slices.Contains(types, "nagare.subscription.disabled.v1") {
		t.Fatalf("event types without kura = %v", types)
	}

	ep := newEndpoint(t)
	subscribe := func(eventTypes ...string) apiResponse {
		return n.call(tenant, http.MethodPost, "/nagare/v1/subscriptions", map[string]any{"url": ep.server.URL + "/hooks", "event_types": eventTypes})
	}
	expectProblem(t, "kura without the contract", subscribe("kura.*"), http.StatusForbidden, "KUMI-0003")
	expectProblem(t, "kura next to kiroku", subscribe("kiroku.*", "kura.transaction.created.v1"), http.StatusForbidden, "KUMI-0003")
	expectProblem(t, "a type of no product", subscribe("kura.balance.*"), http.StatusUnprocessableEntity, "NAGARE-0002")
	sub := n.subscribe(tenant, ep, "kiroku.*", "nagare.*")
	expectProblem(t, "a change to kura", n.call(tenant, http.MethodPatch, "/nagare/v1/subscriptions/"+sub.Subscription.ID,
		map[string]any{"event_types": []string{"kura.*"}}), http.StatusForbidden, "KUMI-0003")

	dropped, kept := newTransactionEvent(), newTransactionEvent()
	publish(t, tenant, dropped)
	publish(t, control, kept)
	waitForStream(t, n, control, 1)
	expectNotKept(t, dropped)
}

// TestATenantThatStopsContractingKeepsItsSubscriptionButStopsReceiving is the choice of ADR 25: the subscription stays
// as it is, the events of the product stop at the ingest, and contracting it again resumes the delivery.
func TestATenantThatStopsContractingKeepsItsSubscriptionButStopsReceiving(t *testing.T) {
	tenant := newTenant()
	control := newTenant()
	n := startNagare(t)
	ep := newEndpoint(t)
	sub := n.subscribe(tenant, ep, "kura.transaction.*")
	n.startDispatch(tenant, ep)

	before := newTransactionEvent()
	publish(t, tenant, before)
	waitForAccepted(t, ep, []kuraEvent{before}, 20*time.Second)

	applyProducts(tenant, 2, "nagare", "kiroku")
	during := newTransactionEvent()
	publish(t, tenant, during)
	publish(t, control, newTransactionEvent())
	waitForStream(t, n, control, 1)
	expectNotKept(t, during)
	var current httpapi.Subscription
	n.callJSON(tenant, http.MethodGet, "/nagare/v1/subscriptions/"+sub.Subscription.ID, nil, http.StatusOK, &current)
	if current.Status != "active" || !slices.Equal(current.EventTypes, []string{"kura.transaction.*"}) {
		t.Fatalf("subscription after the contract ended = %+v", current)
	}

	applyProducts(tenant, 3, "nagare", "kiroku", "kura")
	after := newTransactionEvent()
	publish(t, tenant, after)
	waitForAccepted(t, ep, []kuraEvent{after}, 20*time.Second)
	if ep.countRequestsFor(during.id.String()) != 0 {
		t.Fatalf("the event of the period without the contract was delivered")
	}
}

// applyProducts publishes a new version of the tenant in the registry, as the Kanri does when the contract changes.
func applyProducts(tenant tenancy.Tenant, version int64, products ...string) {
	contracted := map[string]tenancy.Entitlement{}
	for _, product := range products {
		contracted[product] = tenancy.Entitlement{}
	}
	tenants.Registry.Apply(registry.Record{TenantID: tenant.ID, Version: version, Status: tenancy.StatusActive, Products: contracted, UpdatedAt: time.Now().UTC()})
}

// expectNotKept checks the event of a product out of contract after a later event of the same topic was ingested.
func expectNotKept(t *testing.T, e kuraEvent) {
	t.Helper()
	var kept int
	queryAdmin(t, &kept, "SELECT count(*) FROM "+baseSchema+"_nagare.events WHERE id = $1", e.id)
	if kept != 0 {
		t.Fatalf("event %s of a product out of contract was kept", e.id)
	}
}
