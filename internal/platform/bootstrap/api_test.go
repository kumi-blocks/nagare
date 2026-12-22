package bootstrap

import (
	"log/slog"
	"net/http"
	"testing"

	"github.com/kumi-blocks/libs/kumi-auth/go/auth"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/registry"
	"github.com/kumi-blocks/libs/kumi-testkit/go/authtest"

	"github.com/kumi-blocks/nagare/internal/platform/httpkit"
	"github.com/kumi-blocks/nagare/internal/webhooks/httpapi"
)

// newBareRouter is the API without use cases: a request that passes kumi-auth panics.
func newBareRouter(t *testing.T) http.Handler {
	t.Helper()
	gate, err := NewTenantGate(registry.New())
	if err != nil {
		t.Fatal(err)
	}
	logger := slog.New(slog.DiscardHandler)
	router, err := NewAPIRouter(APIRouterConfig{
		Routes: httpapi.NewWebhookRoutes(httpapi.UseCases{}, nil, logger), Verifier: authtest.NewVerifier(), Resolver: gate,
		DocsMode: httpkit.DocsProtected, Logger: logger,
	})
	if err != nil {
		t.Fatal(err)
	}
	return router
}

// TestEveryRouteRefusesWhoItsScopeDoesNotTake sends each refused request of the contract to every route (ADR 42).
func TestEveryRouteRefusesWhoItsScopeDoesNotTake(t *testing.T) {
	spec, err := httpapi.ExportSpec()
	if err != nil {
		t.Fatal(err)
	}
	policy, err := auth.NewRoutePolicyFromOpenAPI(spec, httpapi.SecurityScheme)
	if err != nil {
		t.Fatal(err)
	}
	undenied, err := authtest.FindUndeniedRoutes(newBareRouter(t), policy)
	if err != nil {
		t.Fatal(err)
	}
	for _, route := range undenied {
		t.Error(route)
	}
}

// TestOnlyKumiAuthTellsCallersApart keeps the rule of who calls in the scopes (ADR 42).
func TestOnlyKumiAuthTellsCallersApart(t *testing.T) {
	findings, err := authtest.FindCallerChecks("../..")
	if err != nil {
		t.Fatal(err)
	}
	for _, finding := range findings {
		t.Error(finding)
	}
}
