package httpkit

import (
	"log/slog"
	"net/http"

	"github.com/kumi-blocks/libs/kumi-auth/go/auth"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"
)

const (
	ScopeSubscriptionsRead  auth.Permission = "nagare:subscriptions:read"
	ScopeSubscriptionsWrite auth.Permission = "nagare:subscriptions:write"
	ScopeDeliveriesRead     auth.Permission = "nagare:deliveries:read"
	ScopeDeliveriesWrite    auth.Permission = "nagare:deliveries:write"
)

// RoutePermissions is keyed by the exact ServeMux pattern; a route missing here answers 403 (deny by default).
var RoutePermissions = map[string]auth.Permission{
	"GET /nagare/v1/event-types":                                                     ScopeSubscriptionsRead,
	"POST /nagare/v1/subscriptions":                                                  ScopeSubscriptionsWrite,
	"GET /nagare/v1/subscriptions":                                                   ScopeSubscriptionsRead,
	"GET /nagare/v1/subscriptions/{subscription_id}":                                 ScopeSubscriptionsRead,
	"PATCH /nagare/v1/subscriptions/{subscription_id}":                               ScopeSubscriptionsWrite,
	"DELETE /nagare/v1/subscriptions/{subscription_id}":                              ScopeSubscriptionsWrite,
	"POST /nagare/v1/subscriptions/{subscription_id}/secret/rotate":                  ScopeSubscriptionsWrite,
	"GET /nagare/v1/subscriptions/{subscription_id}/deliveries":                      ScopeDeliveriesRead,
	"GET /nagare/v1/subscriptions/{subscription_id}/deliveries/{delivery_id}":        ScopeDeliveriesRead,
	"POST /nagare/v1/subscriptions/{subscription_id}/deliveries/{delivery_id}/retry": ScopeDeliveriesWrite,
	"POST /nagare/v1/subscriptions/{subscription_id}/replays":                        ScopeDeliveriesWrite,
}

const unknownRoutePattern = "/nagare/v1/"

func NewRoutePolicy() (*auth.RoutePolicy, error) {
	return auth.NewRoutePolicy(RoutePermissions, unknownRoutePattern)
}

func NewAuthentication(verifier *auth.Verifier, resolver tenancy.Resolver, logger *slog.Logger) (func(http.Handler) http.Handler, error) {
	policy, err := NewRoutePolicy()
	if err != nil {
		return nil, err
	}
	return auth.NewMiddleware(verifier, policy, resolver, logger), nil
}
