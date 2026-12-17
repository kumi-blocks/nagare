package bootstrap

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/kumi-blocks/libs/kumi-auth/go/auth"
	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	tenantregistry "github.com/kumi-blocks/libs/kumi-tenancy/go/registry"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"
	"github.com/kumi-blocks/libs/kumi-testkit/go/authtest"
)

const (
	activeTenant    = "01990000-0000-7000-8000-00000000000a"
	suspendedTenant = "01990000-0000-7000-8000-00000000000b"
	noProducts      = "01990000-0000-7000-8000-00000000000c"
	closedTenant    = "01990000-0000-7000-8000-00000000000d"
)

func writeTenantsFile(t *testing.T) string {
	t.Helper()
	both := map[string]tenancy.Entitlement{"kura": {}, "nagare": {}}
	records := []map[string]any{
		{"tenant_id": activeTenant, "version": 1, "status": "active", "products": both},
		{"tenant_id": suspendedTenant, "version": 3, "status": "suspended", "status_reason": "fraud", "products": both},
		{"tenant_id": noProducts, "version": 1, "status": "active", "products": map[string]tenancy.Entitlement{}},
		{"tenant_id": closedTenant, "version": 7, "status": "closed", "products": both},
	}
	raw, err := json.Marshal(records)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "tenants.json")
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestTenantRegistryAdmitsOnlyActiveTenantsWithNagare(t *testing.T) {
	logger := slog.New(slog.DiscardHandler)
	cfg := Config{
		Tenancy:  tenancy.Config{Mode: tenancy.ModeShared, Tenants: activeTenant + "=tenant_acme," + suspendedTenant + "=tenant_globex," + noProducts + "=tenant_initech," + closedTenant + "=tenant_hooli"},
		Registry: tenantregistry.Config{Feed: tenantregistry.FeedFile, File: writeTenantsFile(t)},
	}
	resolver, err := buildResolver(cfg, logger)
	if err != nil {
		t.Fatal(err)
	}
	admitted, feed, err := buildTenantAdmission(cfg, resolver, logger)
	if err != nil || feed == nil {
		t.Fatalf("admission: %v %v", feed, err)
	}
	policy, err := auth.NewRoutePolicy(map[string]auth.Permission{"GET /nagare/v1/subscriptions": "nagare:subscriptions:read"})
	if err != nil {
		t.Fatal(err)
	}
	authenticate := auth.NewMiddleware(authtest.NewVerifier(), policy, admitted, logger)
	mux := http.NewServeMux()
	mux.Handle("GET /nagare/v1/subscriptions", authenticate(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })))

	cases := []struct {
		tenant string
		status int
		code   string
	}{
		{activeTenant, http.StatusOK, ""},
		{suspendedTenant, http.StatusUnauthorized, "KUMI-0013"},
		{noProducts, http.StatusForbidden, "KUMI-0003"},
		{closedTenant, http.StatusUnauthorized, "KUMI-0013"},
	}
	for _, c := range cases {
		id, err := ids.Parse(c.tenant)
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(http.MethodGet, "/nagare/v1/subscriptions", nil)
		authtest.SetToken(req, id, "nagare:subscriptions:read")
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		var problem struct {
			Code string `json:"code"`
		}
		_ = json.Unmarshal(rec.Body.Bytes(), &problem)
		if rec.Code != c.status || problem.Code != c.code {
			t.Errorf("tenant %s: %d %s, want %d %s", c.tenant, rec.Code, problem.Code, c.status, c.code)
		}
	}
}

func TestTenantRegistryIsOffWithoutTenancyFeed(t *testing.T) {
	logger := slog.New(slog.DiscardHandler)
	resolver, err := buildResolver(Config{Tenancy: tenancy.Config{Mode: tenancy.ModeShared, Tenants: activeTenant + "=tenant_acme"}}, logger)
	if err != nil {
		t.Fatal(err)
	}
	admitted, feed, err := buildTenantAdmission(Config{}, resolver, logger)
	if err != nil || feed != nil || admitted != resolver {
		t.Fatalf("admission = %v %v %v, want the plain resolver", admitted, feed, err)
	}
}
