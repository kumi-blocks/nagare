package httpapi

import "github.com/kumi-blocks/libs/kumi-auth/go/auth"

const scopesKey = "x-kumi-scopes"

// pageLabel names the console page a scope serves, in both languages of the profile editor (ADR 32, 2.1).
type pageLabel struct {
	EN string `json:"en"`
	PT string `json:"pt"`
}

// customerCallers act on the tenant of their token only. An operator is a person there, in its own tenant (ADR 42).
var customerCallers = []auth.Caller{auth.CallerPerson, auth.CallerApp}

// scopeDeclaration is one scope of the contract. Kagi builds its catalog from it (ADR 32, 2.2) and gives the scope only to
// Callers; kumi-auth refuses everybody else on its routes (ADR 42). Nagare has no scope with a mark, and none with
// grants: the secret of a subscription signs what Nagare delivers and opens nothing in Kumi.
type scopeDeclaration struct {
	Name        string        `json:"name"`
	Description string        `json:"description"`
	Label       pageLabel     `json:"label"`
	Callers     []auth.Caller `json:"callers"`
	Tenant      auth.Reach    `json:"tenant"`
	Marks       []string      `json:"marks,omitempty"`
}

// scopeBlock is the x-kumi-scopes extension at the root of the contract.
type scopeBlock struct {
	Module string             `json:"module"`
	Scopes []scopeDeclaration `json:"scopes"`
}

var (
	pageSubscriptions = pageLabel{EN: "Subscriptions", PT: "Assinaturas"}
	pageDeliveries    = pageLabel{EN: "Deliveries", PT: "Entregas"}
	pageStream        = pageLabel{EN: "Stream", PT: "Stream"}
)

var declaredScopes = scopeBlock{Module: "nagare", Scopes: []scopeDeclaration{
	{Name: scopeSubscriptionsRead, Description: "Read subscriptions and the event types they can receive", Label: pageSubscriptions, Callers: customerCallers, Tenant: auth.ReachOwn},
	{Name: scopeSubscriptionsWrite, Description: "Create, change, pause and delete subscriptions and rotate their secrets", Label: pageSubscriptions, Callers: customerCallers, Tenant: auth.ReachOwn},
	{Name: scopeDeliveriesRead, Description: "Read the deliveries of a subscription and their attempts", Label: pageDeliveries, Callers: customerCallers, Tenant: auth.ReachOwn},
	{Name: scopeDeliveriesWrite, Description: "Retry deliveries, replay the dead ones, recover a period and redeliver an event", Label: pageDeliveries, Callers: customerCallers, Tenant: auth.ReachOwn},
	{Name: scopeEventsRead, Description: "Read the retained events of the tenant", Label: pageStream, Callers: customerCallers, Tenant: auth.ReachOwn},
}}
