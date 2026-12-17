package httpkit_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/danielgtaylor/huma/v2"
	"github.com/danielgtaylor/huma/v2/adapters/humago"
	"github.com/kumi-blocks/libs/kumi-auth/go/auth"
	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-openapi/go/apierr"
	"github.com/kumi-blocks/libs/kumi-ratelimit/go/ratelimit"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"
	"github.com/kumi-blocks/libs/kumi-testkit/go/authtest"
	"github.com/kumi-blocks/libs/kumi-testkit/go/tenanttest"

	"github.com/kumi-blocks/nagare/internal/platform/httpkit"
)

const (
	tenantA    = "01990000-0000-7000-8000-00000000000a"
	tenantB    = "01990000-0000-7000-8000-00000000000b"
	readScope  = "nagare:things:read"
	thingsPath = "/nagare/v1/things"
)

type thingsOutput struct {
	Body struct {
		Status string `json:"status"`
	}
}

func newConfig() huma.Config {
	config := huma.DefaultConfig("Things", "1.0.0")
	config.DocsPath, config.OpenAPIPath, config.SchemasPath, config.CreateHooks = "", "", "", nil
	config.Components.SecuritySchemes = map[string]*huma.SecurityScheme{"bearerAuth": {Type: "http", Scheme: "bearer"}}
	return config
}

func registerThings(mux humago.Mux) huma.API {
	api := humago.New(mux, newConfig())
	apierr.Install(api, nil)
	huma.Register(api, huma.Operation{
		OperationID: "listThings", Method: http.MethodGet, Path: thingsPath,
		Security: []map[string][]string{{"bearerAuth": {readScope}}},
	}, func(context.Context, *struct{}) (*thingsOutput, error) {
		out := &thingsOutput{}
		out.Body.Status = "ok"
		return out, nil
	})
	return api
}

func newRouter(t *testing.T, mode httpkit.DocsMode, rateLimit func(http.Handler) http.Handler) http.Handler {
	t.Helper()
	return newRecordingRouter(t, mode, rateLimit, nil)
}

func newRecordingRouter(t *testing.T, mode httpkit.DocsMode, rateLimit func(http.Handler) http.Handler, recorder auth.AccessRecorder) http.Handler {
	t.Helper()
	spec, err := registerThings(http.NewServeMux()).OpenAPI().YAML()
	if err != nil {
		t.Fatal(err)
	}
	tenants := tenanttest.NewFixture("nagare", 0)
	for _, raw := range []string{tenantA, tenantB} {
		id, parseErr := ids.Parse(raw)
		if parseErr != nil {
			t.Fatal(parseErr)
		}
		tenants.AddTenant(tenancy.Tenant{ID: id})
	}
	resolver, err := tenants.BuildGate()
	if err != nil {
		t.Fatal(err)
	}
	router, err := httpkit.NewRouter(httpkit.RouterConfig{
		Spec:           spec,
		Register:       func(mux humago.Mux) { registerThings(mux) },
		Prefix:         "/nagare/v1",
		Scheme:         "bearerAuth",
		Title:          "Things",
		Verifier:       authtest.NewVerifier(),
		Resolver:       resolver,
		RateLimit:      rateLimit,
		AccessRecorder: recorder,
		DocsMode:       mode,
		Logger:         slog.New(slog.DiscardHandler),
	})
	if err != nil {
		t.Fatal(err)
	}
	return router
}

func send(t *testing.T, h http.Handler, path, tenant string, scopes ...string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, path, nil)
	if tenant != "" {
		tid, err := ids.Parse(tenant)
		if err != nil {
			t.Fatal(err)
		}
		authtest.SetToken(req, tid, scopes...)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func readCode(t *testing.T, rec *httptest.ResponseRecorder) string {
	t.Helper()
	body, _ := io.ReadAll(rec.Body)
	var problem struct {
		Code string `json:"code"`
	}
	_ = json.Unmarshal(body, &problem)
	return problem.Code
}

func TestTheRateLimitAnswers429PerTenantAfterTheScope(t *testing.T) {
	limiter := ratelimit.NewMemoryLimiter(10)
	policy := ratelimit.NewStaticPolicy(ratelimit.Policy{Plan: "default", RequestsPerSecond: 1, Burst: 1})
	router := newRouter(t, httpkit.DocsOff, ratelimit.NewMiddleware(limiter, "nagare", policy, slog.New(slog.DiscardHandler)))

	if rec := send(t, router, thingsPath, tenantA, "other:scope:read"); rec.Code != http.StatusForbidden {
		t.Fatalf("wrong scope: %d", rec.Code)
	}
	first := send(t, router, thingsPath, tenantA, readScope)
	if first.Code != http.StatusOK || first.Header().Get("RateLimit-Policy") == "" {
		t.Fatalf("first: %d %v", first.Code, first.Header())
	}
	denied := send(t, router, thingsPath, tenantA, readScope)
	if denied.Code != http.StatusTooManyRequests || readCode(t, denied) != "KUMI-0012" || denied.Header().Get("Retry-After") == "" {
		t.Fatalf("second: %d %v", denied.Code, denied.Header())
	}
	if other := send(t, router, thingsPath, tenantB, readScope); other.Code != http.StatusOK {
		t.Fatalf("another tenant shares the bucket: %d", other.Code)
	}
}

type accessLog struct {
	accesses []auth.Access
}

func (l *accessLog) RecordAccess(_ context.Context, a auth.Access) {
	l.accesses = append(l.accesses, a)
}

func TestTheAccessRecorderSeesEveryRequestWithAVerifiedToken(t *testing.T) {
	log := &accessLog{}
	router := newRecordingRouter(t, httpkit.DocsOff, nil, log)
	send(t, router, thingsPath, tenantA, readScope)
	send(t, router, thingsPath, tenantA, "other:scope:read")
	send(t, router, thingsPath, "")
	if len(log.accesses) != 2 {
		t.Fatalf("accesses = %+v, want the read and the scope denial", log.accesses)
	}
	read, denied := log.accesses[0], log.accesses[1]
	if read.Status != http.StatusOK || read.Route.OperationID != "listThings" || read.Claims.TenantID.String() != tenantA {
		t.Errorf("read = %+v", read)
	}
	if denied.Status != http.StatusForbidden {
		t.Errorf("denial = %+v", denied)
	}
}

func TestWithoutARateLimitEveryRequestPasses(t *testing.T) {
	router := newRouter(t, httpkit.DocsOff, nil)
	for range 5 {
		if rec := send(t, router, thingsPath, tenantA, readScope); rec.Code != http.StatusOK {
			t.Fatalf("status %d", rec.Code)
		}
	}
}

func TestTheDocsPageFollowsTheMode(t *testing.T) {
	protected := newRouter(t, httpkit.DocsProtected, nil)
	if rec := send(t, protected, "/nagare/v1/docs/", ""); rec.Code != http.StatusUnauthorized || readCode(t, rec) != "KUMI-0002" {
		t.Errorf("protected without token: %d", rec.Code)
	}
	if rec := send(t, protected, "/nagare/v1/docs/openapi.yaml", tenantA, "any:scope:read"); rec.Code != http.StatusOK {
		t.Errorf("protected with token: %d", rec.Code)
	}

	public := newRouter(t, httpkit.DocsPublic, nil)
	if rec := send(t, public, "/nagare/v1/docs/", ""); rec.Code != http.StatusOK {
		t.Errorf("public: %d", rec.Code)
	}

	off := newRouter(t, httpkit.DocsOff, nil)
	if rec := send(t, off, "/nagare/v1/docs/", tenantA, readScope); rec.Code != http.StatusNotFound {
		t.Errorf("off: %d", rec.Code)
	}
}

func TestUnknownRoutesAskForATokenBeforeTheNotFound(t *testing.T) {
	router := newRouter(t, httpkit.DocsOff, nil)
	if rec := send(t, router, "/nagare/v1/nothing", ""); rec.Code != http.StatusUnauthorized {
		t.Errorf("without token: %d", rec.Code)
	}
	if rec := send(t, router, "/nagare/v1/nothing", tenantA, readScope); rec.Code != http.StatusNotFound || readCode(t, rec) != "KUMI-0005" {
		t.Errorf("with token: %d", rec.Code)
	}
	if rec := send(t, router, "/elsewhere", ""); rec.Code != http.StatusNotFound {
		t.Errorf("outside the prefix: %d", rec.Code)
	}
}

func TestParseDocsModeRefusesUnknownModes(t *testing.T) {
	for _, mode := range []string{"protected", "public", "off"} {
		if _, err := httpkit.ParseDocsMode(mode); err != nil {
			t.Errorf("%s: %v", mode, err)
		}
	}
	if _, err := httpkit.ParseDocsMode("open"); err == nil {
		t.Error("accepted open")
	}
}
