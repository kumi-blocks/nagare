package bootstrap

import (
	"context"
	"crypto/rand"
	"log/slog"
	mathrand "math/rand/v2"

	"github.com/kumi-blocks/libs/kumi-core/go/clock"
	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-events/go/consumer"
	pgstore "github.com/kumi-blocks/libs/kumi-store/go/postgres"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"

	"github.com/kumi-blocks/nagare/internal/webhooks/adapters/egress"
	webhookspg "github.com/kumi-blocks/nagare/internal/webhooks/adapters/postgres"
	"github.com/kumi-blocks/nagare/internal/webhooks/command"
	"github.com/kumi-blocks/nagare/internal/webhooks/domain"
	"github.com/kumi-blocks/nagare/internal/webhooks/eventsapi"
	"github.com/kumi-blocks/nagare/internal/webhooks/httpapi"
	"github.com/kumi-blocks/nagare/internal/webhooks/query"
)

const (
	schemaSuffix       = "nagare"
	maxDispatchPerTick = 10
)

func buildRetryPolicy(cfg Config) domain.RetryPolicy {
	policy := domain.DefaultRetryPolicy()
	if len(cfg.RetrySchedule) > 0 {
		policy.Schedule = cfg.RetrySchedule
	}
	policy.Jitter = cfg.RetryJitter
	policy.MaxAge = cfg.DeliveryMaxAge
	policy.CircuitThreshold = cfg.CircuitThreshold
	policy.CircuitBaseDelay = cfg.CircuitBaseDelay
	policy.CircuitMaxDelay = cfg.CircuitMaxDelay
	return policy
}

func buildDisablePolicy(cfg Config) domain.DisablePolicy {
	policy := domain.DefaultDisablePolicy()
	if cfg.DisableAfter > 0 {
		policy.After = cfg.DisableAfter
	}
	return policy
}

func newIngestEvent(store *webhookspg.Store, catalog domain.Catalog, contracts domain.Contracts, clk clock.Clock, cfg Config) *command.IngestEvent {
	return command.NewIngestEvent(command.IngestEventDeps{
		UnitOfWork:    store,
		Subscriptions: store,
		Deliveries:    store,
		Catalog:       catalog,
		Contracts:     contracts,
		IDs:           ids.NewGenerator(clk),
		Clock:         clk,
		MaxAge:        cfg.DeliveryMaxAge,
	})
}

func NewWebhookRoutes(db *pgstore.DB, cipher domain.SecretCipher, guard domain.URLGuard, license httpapi.LicenseGate, contracts domain.Contracts, cfg Config, logger *slog.Logger) (*httpapi.WebhookRoutes, error) {
	catalog, err := domain.LoadCatalog()
	if err != nil {
		return nil, err
	}
	store := webhookspg.NewStore(db)
	clk := clock.System()
	eventDeliveries := command.EventDeliveryDeps{
		UnitOfWork:    store,
		Subscriptions: store,
		Deliveries:    store,
		Events:        store,
		Audit:         store,
		IDs:           ids.NewGenerator(clk),
		Clock:         clk,
		MaxAge:        cfg.DeliveryMaxAge,
		Retention:     cfg.Retention,
	}
	return httpapi.NewWebhookRoutes(httpapi.UseCases{
		ListEventTypes: query.NewListEventTypes(catalog, contracts),
		CreateSubscription: command.NewCreateSubscription(command.CreateSubscriptionDeps{
			UnitOfWork:       store,
			Subscriptions:    store,
			Audit:            store,
			Cipher:           cipher,
			Guard:            guard,
			Catalog:          catalog,
			Contracts:        contracts,
			IDs:              ids.NewGenerator(clk),
			Clock:            clk,
			Random:           rand.Reader,
			MaxSubscriptions: cfg.MaxSubscriptions,
		}),
		UpdateSubscription:   command.NewUpdateSubscription(store, store, store, guard, catalog, contracts, clk),
		DeleteSubscription:   command.NewDeleteSubscription(store, store, store, clk),
		RotateSecret:         command.NewRotateSecret(store, store, store, cipher, clk, rand.Reader),
		GetSubscription:      query.NewGetSubscription(store),
		ListSubscriptions:    query.NewListSubscriptions(store),
		ListDeliveries:       query.NewListDeliveries(store),
		GetDelivery:          query.NewGetDelivery(store),
		RetryDelivery:        command.NewRetryDelivery(store, store, store, clk, cfg.DeliveryMaxAge),
		ReplayDeadDeliveries: command.NewReplayDeadDeliveries(store, store, store, clk, cfg.DeliveryMaxAge),
		ReadEventStream:      query.NewReadEventStream(store, clk, cfg.Retention, query.DefaultStreamPollInterval),
		GetEvent:             query.NewGetEvent(store, clk, cfg.Retention),
		RecoverEvents:        command.NewRecoverEvents(eventDeliveries),
		RedeliverEvent:       command.NewRedeliverEvent(eventDeliveries),
	}, license, logger), nil
}

// NewIngestConsumer takes the tenant of each event from its envelope, without the registry gate: an event written
// before a suspension is still ingested (ADR 21 section 3). The registry only says which products the tenant
// contracted, and an event of another product is dropped (ADR 25).
func NewIngestConsumer(db *pgstore.DB, contracts domain.Contracts, cfg Config, logger *slog.Logger) (*consumer.Consumer, error) {
	catalog, err := domain.LoadCatalog()
	if err != nil {
		return nil, err
	}
	ingester := eventsapi.NewIngester(newIngestEvent(webhookspg.NewStore(db), catalog, contracts, clock.System(), cfg), logger)
	consumerCfg := consumer.Config{
		Name:    eventsapi.ConsumerName + cfg.KafkaGroupSuffix,
		Brokers: cfg.KafkaBrokers,
		Topics:  catalog.ListTopics(),
		Tenants: tenancy.IDResolver{},
		Logger:  logger,
	}
	return consumer.New(consumerCfg, passThroughDeduper{}, ingester.HandleEvent)
}

func NewDispatchLoop(db *pgstore.DB, cipher domain.SecretCipher, sender domain.EndpointSender, contracts domain.Contracts, slots chan struct{}, cfg Config, userAgent string, logger *slog.Logger) (TenantLoop, error) {
	catalog, err := domain.LoadCatalog()
	if err != nil {
		return TenantLoop{}, err
	}
	store := webhookspg.NewStore(db)
	clk := clock.System()
	disabler := command.NewDisableSubscription(command.DisableSubscriptionDeps{
		UnitOfWork:    store,
		Subscriptions: store,
		Audit:         store,
		Ingest:        newIngestEvent(store, catalog, contracts, clk, cfg),
		IDs:           ids.NewGenerator(clk),
		Clock:         clk,
	})
	dispatch, err := command.NewDispatchDeliveries(command.DispatchDeps{
		Deliveries: store,
		Disabler:   disabler,
		Cipher:     cipher,
		Sender:     sender,
		Clock:      clk,
		Random:     mathrand.Float64,
		Slots:      slots,
		Logger:     logger,
	}, command.DispatchConfig{
		Policy:      buildRetryPolicy(cfg),
		Disable:     buildDisablePolicy(cfg),
		Lease:       cfg.Lease,
		MaxInFlight: cfg.MaxInFlight,
		UserAgent:   userAgent,
	})
	if err != nil {
		return TenantLoop{}, err
	}
	return TenantLoop{Name: "webhook-dispatch", Interval: cfg.DispatchInterval, Run: func(ctx context.Context) error {
		for range maxDispatchPerTick {
			claimed, err := dispatch.Execute(ctx)
			if err != nil || claimed == 0 || ctx.Err() != nil {
				return err
			}
		}
		return nil
	}}, nil
}

func NewCleanupLoop(db *pgstore.DB, cfg Config, logger *slog.Logger) (TenantLoop, error) {
	cleanup, err := command.NewCleanUpDeliveries(webhookspg.NewStore(db), clock.System(), cfg.Retention, logger)
	if err != nil {
		return TenantLoop{}, err
	}
	return TenantLoop{Name: "webhook-cleanup", Interval: cfg.CleanupInterval, Run: cleanup.Execute}, nil
}

func NewRewrapLoop(db *pgstore.DB, cipher domain.SecretCipher, cfg Config, logger *slog.Logger) TenantLoop {
	rewrap := command.NewRewrapSecrets(webhookspg.NewStore(db), cipher, logger)
	return TenantLoop{Name: "webhook-rewrap", Interval: cfg.RewrapInterval, Run: rewrap.Execute}
}

func NewSender(policy *egress.Policy, cfg Config) *egress.Sender {
	return egress.NewSender(policy, egress.SenderConfig{Timeout: cfg.SendTimeout}, clock.System())
}

// passThroughDeduper runs every event: the ingest is idempotent by the event id and by (subscription, event).
type passThroughDeduper struct{}

func (passThroughDeduper) ProcessOnce(ctx context.Context, _ string, _ ids.UUID, effect func(context.Context) error) (bool, error) {
	return false, effect(ctx)
}
