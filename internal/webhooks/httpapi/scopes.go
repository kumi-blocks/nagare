package httpapi

const scopesKey = "x-kumi-scopes"

// pageLabel names the console page a scope serves, in both languages of the profile editor (ADR 32, 2.1).
type pageLabel struct {
	EN string `json:"en"`
	PT string `json:"pt"`
}

// scopeDeclaration is one scope Nagare enforces, as Kagi builds its catalog from it (ADR 32, 2.2). Nagare has no
// scope with a mark: none moves money, asks for step-up, belongs to the platform or stays out of the profiles.
type scopeDeclaration struct {
	Name        string    `json:"name"`
	Description string    `json:"description"`
	Label       pageLabel `json:"label"`
	Marks       []string  `json:"marks,omitempty"`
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
	{Name: scopeSubscriptionsRead, Description: "Read subscriptions and the event types they can receive", Label: pageSubscriptions},
	{Name: scopeSubscriptionsWrite, Description: "Create, change, pause and delete subscriptions and rotate their secrets", Label: pageSubscriptions},
	{Name: scopeDeliveriesRead, Description: "Read the deliveries of a subscription and their attempts", Label: pageDeliveries},
	{Name: scopeDeliveriesWrite, Description: "Retry deliveries, replay the dead ones, recover a period and redeliver an event", Label: pageDeliveries},
	{Name: scopeEventsRead, Description: "Read the retained events of the tenant", Label: pageStream},
}}
