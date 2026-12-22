package bootstrap

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/kumi-blocks/libs/kumi-auth/go/auth"
	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-license/go/license"
	"github.com/kumi-blocks/libs/kumi-license/go/license/licensetest"
	tenantregistry "github.com/kumi-blocks/libs/kumi-tenancy/go/registry"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"
	"github.com/kumi-blocks/libs/kumi-testkit/go/authtest"
)

const committedTenants = "../../../config/tenants.json"

var update = flag.Bool("update", false, "rewrite config/tenants.json with the bytes registry.EncodeFile gives")

const (
	activeTenant    = "01990000-0000-7000-8000-00000000000a"
	suspendedTenant = "01990000-0000-7000-8000-00000000000b"
	offTenant       = "01990000-0000-7000-8000-00000000000c"
	closedTenant    = "01990000-0000-7000-8000-00000000000d"
	withoutBlock    = "01990000-0000-7000-8000-00000000000e"
	oldFormat       = "01990000-0000-7000-8000-00000000000f"
)

func encodeTenants(t *testing.T) []byte {
	t.Helper()
	on := map[string]tenantregistry.Extension{"nagare": {AlwaysOn: true}}
	off := map[string]tenantregistry.Extension{"nagare": {}}
	kura := map[string]tenancy.Entitlement{"kura": {}}
	build := func(id string, status tenancy.Status, products map[string]tenancy.Entitlement, extensions map[string]tenantregistry.Extension) tenantregistry.Record {
		tenantID, err := ids.Parse(id)
		if err != nil {
			t.Fatal(err)
		}
		return tenantregistry.Record{TenantID: tenantID, Version: 1, Status: status, Products: products, Extensions: extensions}
	}
	raw, err := tenantregistry.EncodeFile([]tenantregistry.Record{
		build(activeTenant, tenancy.StatusActive, kura, on),
		build(suspendedTenant, tenancy.StatusSuspended, kura, on),
		build(offTenant, tenancy.StatusActive, kura, off),
		build(closedTenant, tenancy.StatusClosed, kura, on),
		build(withoutBlock, tenancy.StatusActive, kura, nil),
		build(oldFormat, tenancy.StatusActive, map[string]tenancy.Entitlement{"kura": {}, "nagare": {}}, nil),
	})
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func writeFile(t *testing.T, name string, raw []byte) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// newRegistryChecker is a checker whose license was issued with the tenants file tenants, or for the feed of Kanri when
// tenants is nil.
func newRegistryChecker(t *testing.T, tenants []byte) *license.Checker {
	t.Helper()
	issuer := licensetest.NewIssuer(t)
	claims := licensetest.BuildLicense([]string{"kura"}, time.Now().Add(-time.Hour), time.Now().Add(time.Hour))
	if tenants != nil {
		claims.RegistrySHA256 = license.HashRegistry(tenants)
	}
	cfg := license.Config{File: writeFile(t, "license.jwt", issuer.Issue(t, claims)), CheckEvery: time.Hour}
	checker, err := NewLicenseChecker(cfg, issuer.BuildVerifier(t), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	return checker
}

func buildFileRegistry(t *testing.T) *tenantregistry.Registry {
	t.Helper()
	raw := encodeTenants(t)
	cfg := Config{Registry: tenantregistry.Config{Feed: tenantregistry.FeedFile, File: writeFile(t, "tenants.json", raw)}}
	reg, feed, err := BuildTenantRegistry(cfg, newRegistryChecker(t, raw), slog.New(slog.DiscardHandler))
	if err != nil || feed == nil {
		t.Fatalf("registry: %v %v", feed, err)
	}
	return reg
}

func TestTenantRegistryAdmitsOnlyActiveTenantsWithNagareOn(t *testing.T) {
	logger := slog.New(slog.DiscardHandler)
	admitted, err := NewTenantGate(buildFileRegistry(t))
	if err != nil {
		t.Fatal(err)
	}
	policy, err := auth.NewRoutePolicy(map[string]auth.Scope{"GET /nagare/v1/subscriptions": {
		Name: "nagare:subscriptions:read", Callers: []auth.Caller{auth.CallerPerson, auth.CallerApp}, Tenant: auth.ReachOwn,
	}})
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
		{offTenant, http.StatusForbidden, "KUMI-0018"},
		{closedTenant, http.StatusUnauthorized, "KUMI-0013"},
		{withoutBlock, http.StatusForbidden, "KUMI-0003"},
		{oldFormat, http.StatusOK, ""},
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

func TestProcessDoesNotStartWithoutTenancyFeed(t *testing.T) {
	_, _, err := BuildTenantRegistry(Config{}, newRegistryChecker(t, nil), slog.New(slog.DiscardHandler))
	if err == nil || !strings.Contains(err.Error(), "TENANCY_FEED") {
		t.Fatalf("err = %v, want TENANCY_FEED required", err)
	}
}

func TestTheTenantsFileHasToBeTheOneOfTheLicense(t *testing.T) {
	raw := encodeTenants(t)
	fromFile := func(served []byte) Config {
		return Config{Registry: tenantregistry.Config{Feed: tenantregistry.FeedFile, File: writeFile(t, "tenants.json", served)}}
	}
	fromKafka := Config{Registry: tenantregistry.Config{Feed: tenantregistry.FeedKafka, Brokers: []string{"127.0.0.1:1"}}}
	cases := map[string]struct {
		cfg     Config
		checker *license.Checker
		want    error
	}{
		"the pair":                               {fromFile(raw), newRegistryChecker(t, raw), nil},
		"one more space":                         {fromFile(append(slices.Clone(raw), ' ')), newRegistryChecker(t, raw), license.ErrRegistryMismatch},
		"a file with a license without a hash":   {fromFile(raw), newRegistryChecker(t, nil), license.ErrRegistryMode},
		"the feed with a license with a hash":    {fromKafka, newRegistryChecker(t, raw), license.ErrRegistryMode},
		"the feed with a license without a hash": {fromKafka, newRegistryChecker(t, nil), nil},
	}
	for name, c := range cases {
		if _, _, err := BuildTenantRegistry(c.cfg, c.checker, slog.New(slog.DiscardHandler)); !errors.Is(err, c.want) {
			t.Errorf("%s: err = %v, want %v", name, err, c.want)
		}
	}
}

func TestAReloadWithAnotherFileKeepsTheLastGoodTenants(t *testing.T) {
	raw := encodeTenants(t)
	path := writeFile(t, "tenants.json", raw)
	reg, feed, err := BuildTenantRegistry(Config{Registry: tenantregistry.Config{Feed: tenantregistry.FeedFile, File: path}},
		newRegistryChecker(t, raw), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("[]\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := feed.(*tenantregistry.FileFeed).Reload(context.Background()); !errors.Is(err, license.ErrRegistryMismatch) {
		t.Fatalf("reload = %v, want the mismatch", err)
	}
	if listed := reg.ListTenants(); len(listed) != 6 {
		t.Fatalf("registry has %d tenants after a refused reload, want the 6 of the last good file", len(listed))
	}
}

func TestTheCommittedDevTenantsHaveKuraAndBothExtensionsOn(t *testing.T) {
	records, err := tenantregistry.ReadFile(committedTenants)
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := tenantregistry.EncodeFile(records)
	if err != nil {
		t.Fatal(err)
	}
	if *update {
		if err = os.WriteFile(committedTenants, encoded, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	committed, err := os.ReadFile(committedTenants)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(committed, encoded) {
		t.Errorf("%s is not what registry.EncodeFile writes: run make tenants and commit", committedTenants)
	}
	listed := make([]string, 0, len(records))
	for _, rec := range records {
		if _, ok := rec.Products["kura"]; !ok || rec.Status != tenancy.StatusActive || len(rec.Products) != 1 ||
			!rec.Extensions[moduleName].AlwaysOn || !rec.Extensions[auditExtension].AlwaysOn {
			t.Errorf("tenant %s is %s with %v and %v", rec.TenantID, rec.Status, rec.Products, rec.Extensions)
		}
		listed = append(listed, rec.TenantID.String())
	}
	if want := []string{"01990000-0000-7000-8000-00000000000a", "01990000-0000-7000-8000-00000000000b"}; !slices.Equal(listed, want) {
		t.Errorf("tenants = %v, want the two dev tenants %v", listed, want)
	}
}
