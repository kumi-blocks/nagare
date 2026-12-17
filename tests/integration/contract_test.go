//go:build integration

package integration

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"testing"

	"github.com/kumi-blocks/libs/kumi-ratelimit/go/ratelimit"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"

	"github.com/kumi-blocks/nagare/internal/webhooks/httpapi"
)

func readProblemCode(t *testing.T, resp apiResponse) string {
	t.Helper()
	var problem struct {
		Code string `json:"code"`
	}
	_ = json.Unmarshal(resp.body, &problem)
	return problem.Code
}

func expectProblem(t *testing.T, name string, resp apiResponse, status int, code string) {
	t.Helper()
	if resp.status != status || readProblemCode(t, resp) != code {
		t.Errorf("%s: %d %s, want %d %s", name, resp.status, resp.body, status, code)
	}
}

// TestEveryRouteAnswersOnlyTheCodesItDeclares drives the error paths of the routes through the real chain; the
// recorder of startNagare fails the test when a route answers a code its operation does not declare.
func TestEveryRouteAnswersOnlyTheCodesItDeclares(t *testing.T) {
	tenant := tenants.FindTenant(t, "tenant_c")
	n := startNagare(t)
	ep := newEndpoint(t)
	sub := n.subscribe(tenant, ep, "kura.transaction.*")
	subPath := "/nagare/v1/subscriptions/" + sub.Subscription.ID
	missing := "/nagare/v1/subscriptions/01990000-0000-7000-8000-0000000000ff"

	expectProblem(t, "no token", n.callWith(n.router, tenant, http.MethodGet, "/nagare/v1/subscriptions", nil), 401, "KUMI-0002")
	expectProblem(t, "wrong scope", n.callWith(n.router, tenant, http.MethodGet, "/nagare/v1/subscriptions", nil, "nagare:deliveries:read"), 403, "KUMI-0004")
	expectProblem(t, "unknown field", n.call(tenant, http.MethodPost, "/nagare/v1/subscriptions", map[string]any{"url": ep.server.URL, "event_types": []string{"kura.*"}, "fee": 1}), 400, "KUMI-0001")
	expectProblem(t, "null event types", n.call(tenant, http.MethodPost, "/nagare/v1/subscriptions", map[string]any{"url": ep.server.URL, "event_types": nil}), 400, "KUMI-0001")
	expectProblem(t, "bad filter", n.call(tenant, http.MethodPost, "/nagare/v1/subscriptions", map[string]any{"url": ep.server.URL, "event_types": []string{"Kura"}}), 400, "KUMI-0001")
	expectProblem(t, "unknown type", n.call(tenant, http.MethodPost, "/nagare/v1/subscriptions", map[string]any{"url": ep.server.URL, "event_types": []string{"kura.balance.*"}}), 422, "NAGARE-0002")
	expectProblem(t, "unsafe url", n.call(tenant, http.MethodPost, "/nagare/v1/subscriptions", map[string]any{"url": "https://10.0.0.1/kumi", "event_types": []string{"kura.*"}}), 422, "NAGARE-0001")
	expectProblem(t, "bad id", n.call(tenant, http.MethodGet, "/nagare/v1/subscriptions/not-a-uuid", nil), 400, "KUMI-0001")
	expectProblem(t, "missing subscription", n.call(tenant, http.MethodGet, missing, nil), 404, "KUMI-0005")
	expectProblem(t, "missing on delete", n.call(tenant, http.MethodDelete, missing, nil), 404, "KUMI-0005")
	expectProblem(t, "empty patch", n.call(tenant, http.MethodPatch, subPath, map[string]any{}), 400, "KUMI-0001")
	expectProblem(t, "bad status", n.call(tenant, http.MethodPatch, subPath, map[string]any{"status": "gone"}), 400, "KUMI-0001")
	expectProblem(t, "bad limit", n.call(tenant, http.MethodGet, "/nagare/v1/subscriptions?limit=500", nil), 400, "KUMI-0001")
	expectProblem(t, "bad cursor", n.call(tenant, http.MethodGet, "/nagare/v1/subscriptions?cursor=nope", nil), 400, "KUMI-0011")
	expectProblem(t, "bad delivery status", n.call(tenant, http.MethodGet, subPath+"/deliveries?status=lost", nil), 400, "KUMI-0001")
	expectProblem(t, "missing delivery", n.call(tenant, http.MethodGet, subPath+"/deliveries/01990000-0000-7000-8000-0000000000ff", nil), 404, "KUMI-0005")
	expectProblem(t, "missing retry", n.call(tenant, http.MethodPost, subPath+"/deliveries/01990000-0000-7000-8000-0000000000ff/retry", nil), 404, "KUMI-0005")
	expectProblem(t, "inverted replay", n.call(tenant, http.MethodPost, subPath+"/replays", map[string]any{"since": "2026-12-14T00:00:00Z", "until": "2026-12-13T00:00:00Z"}), 400, "KUMI-0001")
	expectProblem(t, "overlap too long", n.call(tenant, http.MethodPost, subPath+"/secret/rotate", map[string]any{"overlap_seconds": 999999}), 400, "KUMI-0001")

	var rotation httpapi.SecretRotation
	n.callJSON(tenant, http.MethodPost, subPath+"/secret/rotate", nil, http.StatusOK, &rotation)
	if rotation.Secret == "" || rotation.PreviousSecretExpiresAt == nil {
		t.Errorf("rotation without a body uses the default overlap: %+v", rotation)
	}

	n.cfg.MaxSubscriptions = 1
	limited := n.recorder.Wrap(n.newRouter(tenants.Resolver, nil))
	expectProblem(t, "subscription limit", n.callWith(limited, tenant, http.MethodPost, "/nagare/v1/subscriptions", map[string]any{"url": ep.server.URL + "/hooks", "event_types": []string{"kura.*"}}, allScopes...), 422, "NAGARE-0003")
}

func TestAnExpiredLicenseRefusesOnlyNewSubscriptions(t *testing.T) {
	tenant := tenants.FindTenant(t, "tenant_c")
	n := startNagare(t)
	ep := newEndpoint(t)
	sub := n.subscribe(tenant, ep, "kura.transaction.*")
	subPath := "/nagare/v1/subscriptions/" + sub.Subscription.ID

	n.license.expire()

	resp := n.call(tenant, http.MethodPost, "/nagare/v1/subscriptions", map[string]any{"url": ep.server.URL + "/hooks", "event_types": []string{"kura.*"}})
	expectProblem(t, "create", resp, http.StatusForbidden, "KUMI-0017")
	n.callJSON(tenant, http.MethodGet, "/nagare/v1/subscriptions", nil, http.StatusOK, nil)
	n.callJSON(tenant, http.MethodGet, subPath+"/deliveries", nil, http.StatusOK, nil)
	n.callJSON(tenant, http.MethodPatch, subPath, map[string]any{"status": "paused"}, http.StatusOK, nil)
	n.callJSON(tenant, http.MethodPost, subPath+"/secret/rotate", map[string]any{"overlap_seconds": 0}, http.StatusOK, nil)
	n.callJSON(tenant, http.MethodPost, subPath+"/replays", map[string]any{"since": "2026-12-13T00:00:00Z", "until": "2026-12-14T00:00:00Z"}, http.StatusAccepted, nil)
	n.callJSON(tenant, http.MethodDelete, subPath, nil, http.StatusNoContent, nil)

	unauthenticated := n.callWith(n.router, tenant, http.MethodPost, "/nagare/v1/subscriptions", map[string]any{"url": ep.server.URL, "event_types": []string{"kura.*"}})
	expectProblem(t, "no token sees no license state", unauthenticated, http.StatusUnauthorized, "KUMI-0002")
}

func TestTheRateLimitOfTheTenantAnswers429(t *testing.T) {
	a := tenants.FindTenant(t, "tenant_c")
	b := tenants.FindTenant(t, "tenant_d")
	n := startNagare(t)
	limiter := ratelimit.NewMemoryLimiter(100)
	policy := ratelimit.NewStaticPolicy(ratelimit.Policy{Plan: "default", RequestsPerSecond: 1, Burst: 2})
	router := n.recorder.Wrap(n.newRouter(tenants.Resolver, ratelimit.NewMiddleware(limiter, "nagare", policy, slog.New(slog.DiscardHandler))))
	call := func(tenant tenancy.Tenant) apiResponse {
		return n.callWith(router, tenant, http.MethodGet, "/nagare/v1/event-types", nil, allScopes...)
	}

	for i := range 2 {
		if resp := call(a); resp.status != http.StatusOK {
			t.Fatalf("request %d inside the burst: %d %s", i, resp.status, resp.body)
		}
	}
	expectProblem(t, "over the burst", call(a), http.StatusTooManyRequests, "KUMI-0012")
	if resp := call(b); resp.status != http.StatusOK {
		t.Fatalf("another tenant was limited: %d", resp.status)
	}
}
