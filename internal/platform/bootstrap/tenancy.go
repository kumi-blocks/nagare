package bootstrap

import (
	"context"
	"errors"
	"log/slog"

	"github.com/kumi-blocks/libs/kumi-core/go/errs"
	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	tenantsrest "github.com/kumi-blocks/libs/kumi-hashira-client/go/tenants/v1/rest"
	"github.com/kumi-blocks/libs/kumi-runtime/go/app"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/hashira"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/provisioning"
	tenantregistry "github.com/kumi-blocks/libs/kumi-tenancy/go/registry"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/kumi-blocks/nagare/internal/platform/provision"
	"github.com/kumi-blocks/nagare/internal/platform/registry"
)

const (
	hashiraBlock  = "nagare"
	tenantProduct = "nagare"
)

// buildTenantAdmission puts the tenant registry in front of the request resolver when TENANCY_FEED is set (ADR 13):
// the registry admits the tenant, the resolver still gives its schema. The event ingest keeps the plain resolver.
func buildTenantAdmission(cfg Config, resolver tenancy.Resolver, logger *slog.Logger) (tenancy.Resolver, tenantregistry.Feed, error) {
	if !cfg.Registry.Enabled() {
		logger.Warn("tenant registry is off, set TENANCY_FEED to kafka or file")
		return resolver, nil, nil
	}
	reg := tenantregistry.New()
	feed, err := tenantregistry.NewFeed(cfg.Registry, reg, cfg.KafkaBrokers, logger)
	if err != nil {
		return nil, nil, err
	}
	gate, err := tenantregistry.NewGate(reg, tenantProduct, resolver)
	if err != nil {
		return nil, nil, err
	}
	logger.Info("admitting tenants by the tenant registry", "feed", cfg.Registry.Feed, "product", tenantProduct)
	return gate, feed, nil
}

func addTenantAdmission(a *app.App, cfg Config, resolver tenancy.Resolver) (tenancy.Resolver, error) {
	admitted, feed, err := buildTenantAdmission(cfg, resolver, a.Logger())
	if err != nil || feed == nil {
		return admitted, err
	}
	a.AddAPI(feed)
	a.AddReadinessCheck("tenant-registry", feed.Ready)
	return admitted, nil
}

// buildResolver resolves request and event tenants from static config or from Hashira (TENANCY_SOURCE).
func buildResolver(cfg Config, logger *slog.Logger) (tenancy.Resolver, error) {
	if err := cfg.Tenancy.ValidateSource(); err != nil {
		return nil, err
	}
	if cfg.Tenancy.Source != tenancy.SourceHashira {
		return tenancy.NewStaticResolver(cfg.Tenancy)
	}
	hashiraCfg := cfg.Hashira
	if hashiraCfg.Block == "" {
		hashiraCfg.Block = hashiraBlock
	}
	tokens, err := hashira.NewClientCredentials(hashiraCfg.Token)
	if err != nil {
		return nil, err
	}
	resolver, err := hashira.NewResolver(hashiraCfg, tokens, hashira.WithLogger(logger))
	if err != nil {
		return nil, err
	}
	logger.Info("resolving tenants from hashira", "url", hashiraCfg.URL, "block", hashiraCfg.Block)
	if !hasStaticTenants(cfg.Tenancy) {
		return resolver, nil
	}
	static, err := tenancy.NewStaticResolver(cfg.Tenancy)
	if err != nil {
		return nil, err
	}
	return &layeredResolver{static: static, hashira: resolver}, nil
}

// layeredResolver serves the tenants of TENANCY_TENANTS locally (dev and bootstrap tenants that do not
// exist in Hashira) and asks Hashira for every other tenant.
type layeredResolver struct {
	static  *tenancy.StaticResolver
	hashira *hashira.Resolver
}

func (r *layeredResolver) Resolve(ctx context.Context, id ids.UUID) (tenancy.Tenant, error) {
	if tenant, err := r.static.Resolve(ctx, id); err == nil {
		return tenant, nil
	}
	return r.hashira.Resolve(ctx, id)
}

func (r *layeredResolver) ApplyTenant(t tenantsrest.Tenant) { r.hashira.ApplyTenant(t) }

func (r *layeredResolver) Invalidate(id ids.UUID) { r.hashira.Invalidate(id) }

func (r *layeredResolver) InvalidateAll() { r.hashira.InvalidateAll() }

// eventResolver lets the ingest skip the events of tenants that did not contract webhooks instead of
// sending them to the dead letter topic: they resolve to a tenant with no schema.
type eventResolver struct {
	tenancy.Resolver
}

func (r eventResolver) Resolve(ctx context.Context, id ids.UUID) (tenancy.Tenant, error) {
	tenant, err := r.Resolver.Resolve(ctx, id)
	if errs.HasCode(err, errs.ModuleNotContracted) {
		return tenancy.Tenant{ID: id}, nil
	}
	return tenant, err
}

func hasStaticTenants(cfg tenancy.Config) bool {
	return cfg.Tenants != "" || cfg.TenantsFile != ""
}

// addTenantWatcher keeps a Hashira-backed resolver in step with hashira.tenant.v1 in every process that resolves tenants.
func addTenantWatcher(a *app.App, cfg Config, resolver tenancy.Resolver) error {
	cache, ok := resolver.(hashira.Cache)
	if !ok {
		return nil
	}
	if len(cfg.KafkaBrokers) == 0 {
		return errors.New("KAFKA_BROKERS is required with TENANCY_SOURCE=hashira to receive tenant changes")
	}
	watcher, err := hashira.NewWatcher(hashira.WatcherConfig{Brokers: cfg.KafkaBrokers, Topic: cfg.Hashira.Topic, Logger: a.Logger()}, cache)
	if err != nil {
		return err
	}
	if a.RunMode().RunsAPI() {
		a.AddAPI(watcher)
	} else {
		a.AddWorker(watcher)
	}
	return nil
}

// buildRegistry is what the dispatch and cleanup workers iterate: the static tenants plus the tenants
// the provisioner marked in the database.
func buildRegistry(cfg Config, databaseURL string) (*registry.Registry, error) {
	var static []tenancy.Tenant
	if cfg.Tenancy.Source != tenancy.SourceHashira || hasStaticTenants(cfg.Tenancy) {
		resolver, err := tenancy.NewStaticResolver(cfg.Tenancy)
		if err != nil {
			return nil, err
		}
		static = resolver.ListTenants()
	}
	return registry.New(databaseURL, static)
}

func addProvisioner(a *app.App, cfg Config) error {
	if cfg.ProvisionerDatabaseURL == "" {
		return errors.New("NAGARE_PROVISIONER_DATABASE_URL is required to run the provisioner worker")
	}
	provisioner, err := provision.New(a.Logger(), provision.Options{
		DatabaseURL: cfg.ProvisionerDatabaseURL,
		AppRole:     cfg.AppRole,
	})
	if err != nil {
		return err
	}
	workerCfg := provisioning.Config{Block: hashiraBlock, Brokers: cfg.KafkaBrokers, Source: eventSource, Logger: a.Logger()}
	if cfg.KafkaGroupSuffix != "" {
		workerCfg.ClientOptions = []kgo.Opt{kgo.ConsumerGroup(hashiraBlock + "-provisioner" + cfg.KafkaGroupSuffix)}
	}
	worker, err := provisioning.NewWorker(workerCfg, provisioner)
	if err != nil {
		return err
	}
	a.AddWorker(worker, tenantUpgrade{provisioner: provisioner})
	return nil
}

// tenantUpgrade runs once when the provisioner worker starts; see Provisioner.UpgradeProvisioned.
type tenantUpgrade struct {
	provisioner *provision.Provisioner
}

func (u tenantUpgrade) Name() string { return "nagare-tenant-upgrade" }

func (u tenantUpgrade) Run(ctx context.Context) error { return u.provisioner.UpgradeProvisioned(ctx) }
