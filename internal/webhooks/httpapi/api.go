package httpapi

import (
	"context"
	"log/slog"
	"net/http"
	"reflect"

	"github.com/danielgtaylor/huma/v2"
	"github.com/danielgtaylor/huma/v2/adapters/humago"
	"github.com/kumi-blocks/libs/kumi-auth/go/auth"
	"github.com/kumi-blocks/libs/kumi-core/go/errs"
	"github.com/kumi-blocks/libs/kumi-openapi/go/apierr"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"

	"github.com/kumi-blocks/nagare/internal/errcodes"
	"github.com/kumi-blocks/nagare/internal/webhooks/command"
	"github.com/kumi-blocks/nagare/internal/webhooks/query"
)

const (
	SecurityScheme = "bearerAuth"
	RoutePrefix    = "/nagare/v1"
	surfaceKey     = "x-kumi-surface"
	surfaceQuery   = "query"
	surfaceWrite   = "write"
	auditKey       = "x-kumi-audit"
)

var webhooksTracer = otel.Tracer("github.com/kumi-blocks/nagare/internal/webhooks/httpapi")

const apiDescription = "Webhook subscriptions of Nagare, the Kumi streaming hub: a tenant subscribes an HTTPS endpoint to event types " +
	"and receives each event as a signed `POST`.\n\n" +
	"## Tenant\n" +
	"The tenant comes only from the `tid` claim of the access token. It never appears in the path, the body or a header. " +
	"The scope of each operation is in its `security` requirement (`bearerAuth`).\n\n" +
	"## On and off\n" +
	"Nagare is an extension the tenant turns on and off in Kanri, 2 minutes after it asks. While it is off every operation answers `403` `KUMI-0018`, " +
	"no event is kept and no webhook is sent; the deliveries that were waiting become `dead`, with the reason in `last_error`. " +
	"The subscriptions and their secrets stay. When it is on again they receive the events from then on: the events of the " +
	"period it was off are not recovered, and the deliveries that ended are sent again only on request, with `retry`, `replays` or `recover`.\n\n" +
	"## Event types\n" +
	"`GET /nagare/v1/event-types` lists the types a subscription can receive: those of the products the tenant contracted and of their extensions. " +
	"A filter in `event_types` is a type (`kura.transaction.created.v1`) or a prefix ending in `.*` at a segment boundary " +
	"(`kura.transaction.*`, `kura.*`). A filter that matches no type of any product is `422` `NAGARE-0002`; one that matches " +
	"only types of products the tenant did not contract is `403` `KUMI-0003`. A subscription receives only events that " +
	"happened after it was created. When the tenant stops contracting a product, its subscriptions stay as they are and stop " +
	"receiving the events of that product; the events already received stay readable for the retention.\n\n" +
	"## Delivery\n" +
	"Each event is sent as a structured CloudEvent (`application/cloudevents+json`) with the " +
	"[Standard Webhooks](https://www.standardwebhooks.com/) headers:\n\n" +
	"| Header | Value |\n" +
	"|---|---|\n" +
	"| `webhook-id` | the event id; the same on every attempt and replay |\n" +
	"| `webhook-timestamp` | Unix seconds of the attempt |\n" +
	"| `webhook-signature` | `v1,<base64 HMAC-SHA256 of \"<webhook-id>.<webhook-timestamp>.<body>\">`; two space-separated signatures while a rotated secret overlaps |\n\n" +
	"Verify the signature with the subscription secret (the bytes after `whsec_`, base64-decoded), reject timestamps more than " +
	"5 minutes away, and answer `2xx` quickly.\n\n" +
	"Delivery is at least once. A redelivery always carries the same `webhook-id`: deduplicate on it. Events are not ordered; " +
	"the resource in `data` carries its `version`.\n\n" +
	"## Retries, dead deliveries and replay\n" +
	"Any answer other than `2xx`, a timeout (10 s), a network error or a redirect is a failure. A failed delivery is retried " +
	"after 30 s, 2 min, 10 min, 30 min, 1 h, 2 h and then every 4 h, with jitter; `Retry-After` on `429` and `503` is honored " +
	"up to 4 h. After 5 failures in a row the subscription is probed with one delivery at a time and the others wait without " +
	"using attempts. A delivery that has not succeeded 72 h after it was created becomes `dead`. Dead deliveries are listed " +
	"with `status=dead` and sent again with `retry` or `replays`.\n\n" +
	"## Reading events, recover and redeliver\n" +
	"Every event of the tenant is kept for 30 days and read in arrival order with `GET /nagare/v1/events`, a webhook " +
	"or not. Keep `next_cursor` and send it as `cursor` on the next read: it is returned on every page, also an empty " +
	"one, and nothing is stored on the server, so several readers do not interfere. A cursor older than the retention is " +
	"`410` `NAGARE-0005`; read again without a cursor to start at the oldest retained event. `wait` holds an empty read " +
	"open up to 20 s until an event arrives.\n\n" +
	"`recover` sends again to a subscription every retained event of a period it receives, delivered or not; `redeliver` " +
	"sends one event. Both keep the `webhook-id`, so the endpoint's deduplication absorbs what it already processed.\n\n" +
	"## Automatic disable\n" +
	"A subscription whose endpoint answers `410 Gone`, or fails without a success for 5 days, becomes `disabled`: it " +
	"stops receiving deliveries, and `nagare.subscription.disabled.v1` is added to the event stream and delivered to the " +
	"tenant's other subscriptions that match it. Events keep being stored. Set `status` back to `active` and call " +
	"`recover` from when the endpoint stopped, within the 30 days.\n\n" +
	"## Secrets\n" +
	"The secret is returned once, when the subscription is created and when it is rotated. A rotation keeps the previous " +
	"secret signing alongside the new one for `overlap_seconds`.\n\n" +
	"## Errors\n" +
	"All errors are `application/problem+json` (RFC 9457). Decide by `code`, never by `title` or `detail`. Each operation " +
	"lists the codes it can return in `x-kumi-error-codes`."

// LicenseGate refuses the administrative operations when the license expired (kumi-license Checker).
type LicenseGate interface {
	RequireActive(ctx context.Context) error
}

type UseCases struct {
	ListEventTypes       *query.ListEventTypes
	CreateSubscription   *command.CreateSubscription
	UpdateSubscription   *command.UpdateSubscription
	DeleteSubscription   *command.DeleteSubscription
	RotateSecret         *command.RotateSecret
	GetSubscription      *query.GetSubscription
	ListSubscriptions    *query.ListSubscriptions
	ListDeliveries       *query.ListDeliveries
	GetDelivery          *query.GetDelivery
	RetryDelivery        *command.RetryDelivery
	ReplayDeadDeliveries *command.ReplayDeadDeliveries
	ReadEventStream      *query.ReadEventStream
	GetEvent             *query.GetEvent
	RecoverEvents        *command.RecoverEvents
	RedeliverEvent       *command.RedeliverEvent
}

type WebhookRoutes struct {
	useCases UseCases
	license  LicenseGate
	logger   *slog.Logger
}

func NewWebhookRoutes(useCases UseCases, license LicenseGate, logger *slog.Logger) *WebhookRoutes {
	return &WebhookRoutes{useCases: useCases, license: license, logger: logger}
}

// NewConfig turns off the docs, spec and schema routes of huma (kumi-openapi apidocs serves them) and the $schema
// link in bodies. The routes keep the product prefix, so the server is the edge host alone (ADR 12).
func NewConfig() huma.Config {
	config := huma.DefaultConfig("Kumi Webhooks API", "1.0.0")
	config.Info.Description = apiDescription
	config.Info.License = &huma.License{Name: "Proprietary", Identifier: "LicenseRef-Proprietary"}
	config.Info.Contact = &huma.Contact{Name: "Kumi", URL: "https://kumi.dev"}
	config.Servers = []*huma.Server{{URL: "https://api.kumi.dev", Description: "Edge"}}
	config.Components.SecuritySchemes = map[string]*huma.SecurityScheme{
		SecurityScheme: {Type: "http", Scheme: "bearer", BearerFormat: "JWT", Description: "The `tid` claim selects the tenant."},
	}
	config.Tags = []*huma.Tag{
		{Name: "event-types", Description: "The event types a subscription can receive."},
		{Name: "subscriptions", Description: "Endpoints subscribed to event types."},
		{Name: "deliveries", Description: "Each event sent to a subscription, its attempts, retry and replay."},
		{Name: "events", Description: "The tenant's events of the last 30 days, read by cursor, recovered and redelivered."},
	}
	config.Extensions = map[string]any{scopesKey: declaredScopes}
	config.DocsPath = ""
	config.OpenAPIPath = ""
	config.SchemasPath = ""
	config.CreateHooks = nil
	return config
}

// ListChain is what every route can answer: the kumi-auth and runtime chain plus what kumi-tenancy answers when the
// tenant has Nagare off, KUMI-0018, or has a record older than the extensions without it, KUMI-0003.
func ListChain() []errs.Definition {
	return append(apierr.DefaultChain(), errs.ModuleNotContracted, errs.ExtensionDisabled)
}

// NewAPI registers every operation on mux. Arrays are not nullable: a nil slice is never answered and a null array
// in a request is refused, as in the contract before huma.
func NewAPI(mux humago.Mux, routes *WebhookRoutes) huma.API {
	huma.DefaultArrayNullable = false
	api := humago.New(mux, NewConfig())
	apierr.Install(api, errcodes.ListCatalog(), apierr.WithChain(ListChain()...))
	routes.Register(api)
	addWebhookEvent(api)
	return api
}

// ExportSpec is the OpenAPI document the service serves, in YAML: the routes are registered on a mux that is thrown
// away. The openapi subcommand prints it, the route policy is built from it and the docs page serves it.
func ExportSpec() ([]byte, error) {
	return NewAPI(http.NewServeMux(), NewWebhookRoutes(UseCases{}, exportOnly{}, slog.New(slog.DiscardHandler))).OpenAPI().YAML()
}

type exportOnly struct{}

func (exportOnly) RequireActive(context.Context) error {
	return errs.New(errs.Internal, "the export API serves no request")
}

func (h *WebhookRoutes) Register(api huma.API) {
	register(api, h, defineQuery("listEventTypes", "/event-types", "List the event types a subscription can receive", "event-types", scopeSubscriptionsRead), h.listEventTypes)
	register(api, h, h.requireActiveLicense(api, defineCommand(http.MethodPost, "createSubscription", "/subscriptions", "Subscribe an endpoint to event types", "subscriptions", scopeSubscriptionsWrite,
		"Answers the secret once. There is no `Idempotency-Key`: replaying the answer would mean storing the secret in clear. "+
			"A retry after a lost answer creates a second subscription; delete the one you did not keep.",
		http.StatusCreated, errcodes.InvalidWebhookURL, errcodes.UnknownEventType, errcodes.SubscriptionLimitReached)), h.createSubscription)
	register(api, h, defineQuery("listSubscriptions", "/subscriptions", "List subscriptions", "subscriptions", scopeSubscriptionsRead, errs.InvalidCursor), h.listSubscriptions)
	register(api, h, defineQuery("getSubscription", "/subscriptions/{subscription_id}", "Get a subscription", "subscriptions", scopeSubscriptionsRead, errs.NotFound), h.getSubscription)
	register(api, h, defineCommand(http.MethodPatch, "updateSubscription", "/subscriptions/{subscription_id}", "Change the endpoint, the filters, the description or pause the subscription", "subscriptions", scopeSubscriptionsWrite,
		"Only the fields sent change. `status: paused` stops sending; new deliveries keep being created and wait, and still "+
			"become `dead` 72 h after they were created. `status: active` on a `disabled` subscription turns it back on with a "+
			"fresh failure count; call `recover` for what it missed.",
		http.StatusOK, errs.NotFound, errcodes.InvalidWebhookURL, errcodes.UnknownEventType), h.updateSubscription)
	register(api, h, defineCommand(http.MethodDelete, "deleteSubscription", "/subscriptions/{subscription_id}", "Delete a subscription and its pending deliveries", "subscriptions", scopeSubscriptionsWrite,
		"", http.StatusNoContent, errs.NotFound), h.deleteSubscription)
	register(api, h, defineCommand(http.MethodPost, "rotateSubscriptionSecret", "/subscriptions/{subscription_id}/secret/rotate", "Issue a new signing secret", "subscriptions", scopeSubscriptionsWrite,
		"The new secret signs from now on. The previous one keeps signing alongside it until `previous_secret_expires_at`, so the "+
			"endpoint can switch without rejecting deliveries. Rotating again drops any older secret at once.",
		http.StatusOK, errs.NotFound), h.rotateSecret)
	register(api, h, defineQuery("listDeliveries", "/subscriptions/{subscription_id}/deliveries", "List the deliveries of a subscription", "deliveries", scopeDeliveriesRead, errs.NotFound, errs.InvalidCursor), h.listDeliveries)
	register(api, h, defineQuery("getDelivery", "/subscriptions/{subscription_id}/deliveries/{delivery_id}", "Get a delivery with its attempts", "deliveries", scopeDeliveriesRead, errs.NotFound), h.getDelivery)
	register(api, h, defineCommand(http.MethodPost, "retryDelivery", "/subscriptions/{subscription_id}/deliveries/{delivery_id}/retry", "Send a dead or pending delivery now", "deliveries", scopeDeliveriesWrite,
		"A `dead` delivery goes back to `pending` with its attempts and expiry reset. A `pending` one is moved to now and keeps its "+
			"attempts, expiry and the subscription's circuit. A delivered one, or one being sent at this moment, is `409` `NAGARE-0004`.",
		http.StatusAccepted, errs.NotFound, errcodes.DeliveryNotRetryable), h.retryDelivery)
	register(api, h, defineCommand(http.MethodPost, "replayDeadDeliveries", "/subscriptions/{subscription_id}/replays", "Send again the dead deliveries of a period", "deliveries", scopeDeliveriesWrite,
		"Every `dead` delivery of the subscription whose event happened in `[since, until)` goes back to `pending`, up to 10 000 "+
			"per call. Call again while `replayed` is 10 000.",
		http.StatusAccepted, errs.NotFound), h.replayDeadDeliveries)
	register(api, h, defineCommand(http.MethodPost, "recoverEvents", "/subscriptions/{subscription_id}/recover", "Send again every event of a period the subscription receives", "deliveries", scopeDeliveriesWrite,
		"Every retained event whose `time` is in `[since, until)`, that the subscription receives and that happened after it "+
			"was created, is sent again, delivered or not, with the same `webhook-id`. A missing delivery is created; a `delivered` "+
			"or `dead` one goes back to `pending` with its attempts and expiry reset; a `pending` one is left as it is, so calling "+
			"again is safe. Up to 10 000 events per call: while `has_more`, call again with `since` = `next_since`. A disabled "+
			"subscription is `409` `NAGARE-0006`: set it `active` first.",
		http.StatusAccepted, errs.NotFound, errcodes.SubscriptionDisabled), h.recoverEvents)
	register(api, h, markSensitive(defineQuery("listEvents", "/events", "Read the events of the tenant after a cursor", "events", scopeEventsRead, errs.InvalidCursor, errcodes.CursorExpired)), h.listEvents)
	register(api, h, markSensitive(defineQuery("getEvent", "/events/{event_id}", "Get a retained event", "events", scopeEventsRead, errs.NotFound)), h.getEvent)
	register(api, h, defineCommand(http.MethodPost, "redeliverEvent", "/events/{event_id}/redeliver", "Send one event again to a subscription", "events", scopeDeliveriesWrite,
		"Creates the delivery of a retained event, or sends the existing one again with the same `webhook-id`: a `delivered` or "+
			"`dead` one goes back to `pending` with its attempts and expiry reset, a `pending` one is moved to now. The "+
			"subscription must receive the event type (`422` `NAGARE-0007`) and not be disabled (`409` `NAGARE-0006`); a delivery "+
			"being sent at this moment is `409` `NAGARE-0004`.",
		http.StatusAccepted, errs.NotFound, errcodes.SubscriptionDisabled, errcodes.EventTypeNotSubscribed, errcodes.DeliveryNotRetryable), h.redeliverEvent)
}

const (
	scopeSubscriptionsRead  = "nagare:subscriptions:read"
	scopeSubscriptionsWrite = "nagare:subscriptions:write"
	scopeDeliveriesRead     = "nagare:deliveries:read"
	scopeDeliveriesWrite    = "nagare:deliveries:write"
	scopeEventsRead         = "nagare:events:read"
)

func defineQuery(id, path, summary, tag, scope string, declared ...errs.Definition) huma.Operation {
	return buildOperation(http.MethodGet, id, path, summary, "", tag, scope, surfaceQuery, http.StatusOK, declared)
}

func defineCommand(method, id, path, summary, tag, scope, description string, status int, declared ...errs.Definition) huma.Operation {
	return buildOperation(method, id, path, summary, description, tag, scope, surfaceWrite, status, declared)
}

func buildOperation(method, id, path, summary, description, tag, scope, surface string, status int, declared []errs.Definition) huma.Operation {
	return apierr.Declare(huma.Operation{
		OperationID:   id,
		Method:        method,
		Path:          RoutePrefix + path,
		Summary:       summary,
		Description:   description,
		Tags:          []string{tag},
		DefaultStatus: status,
		Security:      []map[string][]string{{SecurityScheme: {scope}}},
		Extensions:    map[string]any{surfaceKey: surface},
	}, declared...)
}

// markSensitive puts a read in the audit trail under the tenant's sensitive policy: the events carry customer data
// (ADR 23).
func markSensitive(op huma.Operation) huma.Operation {
	op.Extensions[auditKey] = auth.AuditSensitive
	return op
}

// requireActiveLicense documents KUMI-0017 on op and refuses op while the license is expired, so a route cannot
// block without documenting it nor document without blocking. It runs after the token, the scope and the tenant.
func (h *WebhookRoutes) requireActiveLicense(api huma.API, op huma.Operation) huma.Operation {
	op = apierr.Declare(op, errs.LicenseExpired)
	op.Middlewares = append(op.Middlewares, func(ctx huma.Context, next func(huma.Context)) {
		if err := h.license.RequireActive(ctx.Context()); err != nil {
			_ = huma.WriteErr(api, ctx, http.StatusForbidden, "", err)
			return
		}
		next(ctx)
	})
	return op
}

func register[I, O any](api huma.API, h *WebhookRoutes, op huma.Operation, handler func(context.Context, *I) (*O, error)) {
	huma.Register(api, op, func(ctx context.Context, in *I) (*O, error) {
		ctx, span := webhooksTracer.Start(ctx, "handler."+op.OperationID, trace.WithSpanKind(trace.SpanKindServer))
		defer span.End()
		out, err := handler(ctx, in)
		if err != nil {
			h.logFailure(ctx, op.OperationID, err)
		}
		return out, err
	})
}

func (h *WebhookRoutes) logFailure(ctx context.Context, operation string, err error) {
	if kerr, ok := errs.As(err); ok && kerr.Definition().Status < http.StatusInternalServerError {
		return
	}
	h.logger.ErrorContext(ctx, "request failed", "operation", operation, "error", err)
}

func addWebhookEvent(api huma.API) {
	oapi := api.OpenAPI()
	event := oapi.Components.Schemas.Schema(reflect.TypeFor[WebhookEvent](), true, "WebhookEvent")
	header := func(name, description string, required bool, format string) *huma.Param {
		return &huma.Param{Name: name, In: "header", Required: required, Description: description, Schema: &huma.Schema{Type: huma.TypeString, Format: format}}
	}
	if oapi.Webhooks == nil {
		oapi.Webhooks = map[string]*huma.PathItem{}
	}
	oapi.Webhooks["event"] = &huma.PathItem{Post: &huma.Operation{
		OperationID: "receiveEvent",
		Summary:     "An event delivered to a subscription endpoint",
		Security:    []map[string][]string{},
		Parameters: []*huma.Param{
			header("webhook-id", "Event id; the deduplication key.", true, "uuid"),
			header("webhook-timestamp", "Unix seconds of this attempt.", true, ""),
			header("webhook-signature", "`v1,<base64>` signatures, space-separated.", true, ""),
			header("traceparent", "W3C trace context of the delivery.", false, ""),
		},
		RequestBody: &huma.RequestBody{Required: true, Content: map[string]*huma.MediaType{
			"application/cloudevents+json": {Schema: event},
		}},
		Responses: map[string]*huma.Response{"200": {Description: "Any 2xx confirms the delivery"}},
	}}
}
