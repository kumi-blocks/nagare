package bootstrap

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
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
	cfg := Config{Registry: tenantregistry.Config{Feed: tenantregistry.FeedFile, File: writeTenantsFile(t)}}
	reg, feed, err := BuildTenantRegistry(cfg, logger)
	if err != nil || feed == nil {
		t.Fatalf("registry: %v %v", feed, err)
	}
	admitted, err := NewTenantGate(reg)
	if err != nil {
		t.Fatal(err)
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

func TestTenantRegistryListsEveryTenantForTheWorkers(t *testing.T) {
	reg, _, err := BuildTenantRegistry(Config{Registry: tenantregistry.Config{Feed: tenantregistry.FeedFile, File: writeTenantsFile(t)}}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	tenants := reg.ListTenants()
	listed := make([]string, 0, len(tenants))
	for _, tenant := range tenants {
		listed = append(listed, tenant.ID.String())
	}
	if want := []string{activeTenant, suspendedTenant, noProducts, closedTenant}; !slices.Equal(listed, want) {
		t.Errorf("tenants = %v, want %v", listed, want)
	}
}

func TestProcessDoesNotStartWithoutTenancyFeed(t *testing.T) {
	if _, _, err := BuildTenantRegistry(Config{}, slog.New(slog.DiscardHandler)); err == nil || !strings.Contains(err.Error(), "TENANCY_FEED") {
		t.Fatalf("err = %v, want TENANCY_FEED required", err)
	}
}

func TestTheCommittedDevTenantsAreActiveWithNagare(t *testing.T) {
	records, err := tenantregistry.ReadFile(filepath.Join("..", "..", "..", "config", "tenants.json"))
	if err != nil {
		t.Fatal(err)
	}
	listed := make([]string, 0, len(records))
	for _, rec := range records {
		if _, ok := rec.Products[productName]; !ok || rec.Status != tenancy.StatusActive {
			t.Errorf("tenant %s is %s with %v", rec.TenantID, rec.Status, rec.Products)
		}
		listed = append(listed, rec.TenantID.String())
	}
	if want := []string{"01990000-0000-7000-8000-00000000000a", "01990000-0000-7000-8000-00000000000b"}; !slices.Equal(listed, want) {
		t.Errorf("tenants = %v, want the two dev tenants %v", listed, want)
	}
}
