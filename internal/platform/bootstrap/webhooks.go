package bootstrap

import (
	"context"
	"crypto/rand"
	"log/slog"
	mathrand "math/rand/v2"

	"github.com/kumi-blocks/libs/kumi-core/go/clock"
	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-events/go/consumer"
	"github.com/kumi-blocks/libs/kumi-events/go/inbox"
	pgstore "github.com/kumi-blocks/libs/kumi-store/go/postgres"
	tenantregistry "github.com/kumi-blocks/libs/kumi-tenancy/go/registry"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"

	"github.com/kumi-blocks/nagare/internal/webhooks/adapters/egress"
	webhookspg "github.com/kumi-blocks/nagare/internal/webhooks/adapters/postgres"
	tenantcontracts "github.com/kumi-blocks/nagare/internal/webhooks/adapters/tenants"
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

type ingestStore interface {
	domain.UnitOfWork
	domain.SubscriptionRepository
	domain.DeliveryRepository
}

func newIngestEvent(store ingestStore, catalog domain.Catalog, contracts domain.Contracts, clk clock.Clock, cfg Config) *command.IngestEvent {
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
// before a suspension is still ingested (ADR 21 section 3). The registry says whether the tenant has Nagare on, by the
// headers alone and before any work (ADR 41), and which modules it contracted: an event of another one is dropped
// (ADR 25). It reads nothing before waitLoaded returns.
func NewIngestConsumer(db *pgstore.DB, reg *tenantregistry.Registry, waitLoaded func(ctx context.Context) error, cfg Config, logger *slog.Logger) (*consumer.Consumer, error) {
	return newIngestConsumer(webhookspg.NewStore(db), tenantSource{registry: reg, waitLoaded: waitLoaded}, clock.System(), cfg, logger)
}

func newIngestConsumer(store ingestStore, tenants tenantSource, clk clock.Clock, cfg Config, logger *slog.Logger) (*consumer.Consumer, error) {
	catalog, err := domain.LoadCatalog()
	if err != nil {
		return nil, err
	}
	ingester := eventsapi.NewIngester(newIngestEvent(store, catalog, tenantcontracts.NewContracts(tenants.registry), clk, cfg), logger)
	consumerCfg := consumer.Config{
		Name:      eventsapi.ConsumerName + cfg.KafkaGroupSuffix,
		Brokers:   cfg.KafkaBrokers,
		Topics:    catalog.ListTopics(),
		Tenants:   tenancy.IDResolver{},
		Admit:     extensionSwitches{registry: tenants.registry, clock: clk}.admitEvent,
		Extension: moduleName,
		WaitReady: tenants.waitLoaded,
		Logger:    logger,
	}
	deduper := consumer.NewPatientDeduper(passThroughDeduper{}, inbox.IsPassing, logger)
	return consumer.New(consumerCfg, deduper, ingester.HandleEvent)
}

// NewDispatchLoop asks the switch before every batch, so the webhooks stop at the instant the tenant chose and not at the
// next scan of the supervisor.
func NewDispatchLoop(db *pgstore.DB, cipher domain.SecretCipher, sender domain.EndpointSender, reg *tenantregistry.Registry, slots chan struct{}, cfg Config, userAgent string, logger *slog.Logger) (TenantLoop, error) {
	catalog, err := domain.LoadCatalog()
	if err != nil {
		return TenantLoop{}, err
	}
	store := webhookspg.NewStore(db)
	clk := clock.System()
	switches := extensionSwitches{registry: reg, clock: clk}
	disabler := command.NewDisableSubscription(command.DisableSubscriptionDeps{
		UnitOfWork:    store,
		Subscriptions: store,
		Audit:         store,
		Ingest:        newIngestEvent(store, catalog, tenantcontracts.NewContracts(reg), clk, cfg),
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
		tenant, err := tenancy.Require(ctx)
		if err != nil {
			return err
		}
		for range maxDispatchPerTick {
			if !switches.isNagareOn(tenant.ID) {
				return nil
			}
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

// NewIdleCleanupLoop is the cleanup of a tenant with Nagare off: what was still waiting ends as dead, with the reason,
// and the retention goes on. With the registry stale the tenant may have turned Nagare on again, so the deliveries wait.
func NewIdleCleanupLoop(db *pgstore.DB, reg *tenantregistry.Registry, cfg Config, logger *slog.Logger) (TenantLoop, error) {
	return newIdleCleanupLoop(webhookspg.NewStore(db), extensionSwitches{registry: reg, clock: clock.System()}, cfg, logger)
}

func newIdleCleanupLoop(deliveries domain.DeliveryRepository, switches extensionSwitches, cfg Config, logger *slog.Logger) (TenantLoop, error) {
	cleanup, err := command.NewCleanUpDeliveries(deliveries, switches.clock, cfg.Retention, logger)
	if err != nil {
		return TenantLoop{}, err
	}
	end, err := command.NewEndPendingDeliveries(deliveries, switches.clock, logger)
	if err != nil {
		return TenantLoop{}, err
	}
	return TenantLoop{Name: "webhook-cleanup-idle", Interval: idleInterval, Run: func(ctx context.Context) error {
		tenant, err := tenancy.Require(ctx)
		if err != nil {
			return err
		}
		if switches.isNagareKnownOff(tenant.ID) {
			if err := end.Execute(ctx); err != nil {
				return err
			}
		}
		return cleanup.Execute(ctx)
	}}, nil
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
