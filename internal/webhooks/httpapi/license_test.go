package httpapi

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/danielgtaylor/huma/v2"
	"github.com/danielgtaylor/huma/v2/adapters/humago"
	"github.com/kumi-blocks/libs/kumi-core/go/errs"
	"github.com/kumi-blocks/libs/kumi-openapi/go/apierr"

	"github.com/kumi-blocks/nagare/internal/errcodes"
)

type licenseState struct {
	expired bool
}

func (s *licenseState) RequireActive(context.Context) error {
	if s.expired {
		return errs.New(errs.LicenseExpired, "license lic-test expired")
	}
	return nil
}

func TestTheLicenseGateRefusesOnlyWhileTheLicenseIsExpired(t *testing.T) {
	state := &licenseState{}
	h := NewWebhookRoutes(UseCases{}, state, slog.New(slog.DiscardHandler))
	mux := http.NewServeMux()
	api := humago.New(mux, NewConfig())
	apierr.Install(api, errcodes.ListCatalog(), apierr.WithChain(ListChain()...))
	ran := 0
	huma.Register(api, h.requireActiveLicense(api, defineCommand(http.MethodPost, "createThing", "/things", "Create", "things", scopeSubscriptionsWrite, "", http.StatusCreated)),
		func(context.Context, *struct{}) (*struct{}, error) {
			ran++
			return nil, nil
		})

	send := func() *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, RoutePrefix+"/things", nil))
		return rec
	}
	if rec := send(); rec.Code != http.StatusCreated || ran != 1 {
		t.Fatalf("active: %d, ran %d", rec.Code, ran)
	}
	state.expired = true
	rec := send()
	if rec.Code != http.StatusForbidden || !strings.Contains(rec.Body.String(), `"code":"KUMI-0017"`) || ran != 1 {
		t.Fatalf("expired: %d %s, ran %d", rec.Code, rec.Body, ran)
	}
	if rec.Header().Get("Content-Type") != errs.ProblemContentType {
		t.Fatalf("content type %q", rec.Header().Get("Content-Type"))
	}
}
