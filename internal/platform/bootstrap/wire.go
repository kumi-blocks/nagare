package bootstrap

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/kumi-blocks/libs/kumi-auth/go/accessaudit"
	"github.com/kumi-blocks/libs/kumi-auth/go/auth"
	"github.com/kumi-blocks/libs/kumi-auth/go/rotation"
	"github.com/kumi-blocks/libs/kumi-core/go/clock"
	"github.com/kumi-blocks/libs/kumi-keys/go/keys"
	keyslocal "github.com/kumi-blocks/libs/kumi-keys/go/keys/localkey"
	"github.com/kumi-blocks/libs/kumi-keys/go/keys/vaulttransit"
	"github.com/kumi-blocks/libs/kumi-license/go/license"
	"github.com/kumi-blocks/libs/kumi-runtime/go/app"
	"github.com/kumi-blocks/libs/kumi-runtime/go/config"
	"github.com/kumi-blocks/libs/kumi-store/go/postgres"
	tenantregistry "github.com/kumi-blocks/libs/kumi-tenancy/go/registry"

	"github.com/kumi-blocks/nagare/internal/platform/httpkit"
	"github.com/kumi-blocks/nagare/internal/webhooks/adapters/egress"
	"github.com/kumi-blocks/nagare/internal/webhooks/adapters/keyport"
	"github.com/kumi-blocks/nagare/internal/webhooks/adapters/localkey"
	tenantcontracts "github.com/kumi-blocks/nagare/internal/webhooks/adapters/tenants"
	"github.com/kumi-blocks/nagare/internal/webhooks/adapters/vault"
	"github.com/kumi-blocks/nagare/internal/webhooks/domain"
)

const serviceName = "platform-nagare"

func Run(ctx context.Context, version string) error {
	a, err := app.New(ctx, app.Options{ServiceName: serviceName, Version: version})
	if err != nil {
		return err
	}
	cfg, err := config.Load[Config]()
	if err != nil {
		return err
	}
	if err = errors.Join(checkSchemaConfig(cfg), checkDeliveryConfig(cfg)); err != nil {
		return err
	}
	workers, err := parseWorkerSelection(cfg, a.RunMode().RunsWorker())
	if err != nil {
		return err
	}
	checker, err := NewLicenseChecker(cfg.License, nil, a.Logger())
	if err != nil {
		return err
	}
	if err = addLicenseCheck(a, cfg.License, checker); err != nil {
		return err
	}
	tenants, err := addTenantRegistry(a, cfg, checker)
	if err != nil {
		return err
	}
	dbs, err := openDatabases(ctx, a, cfg, a.RunMode().RunsAPI() || workers.Ingest, workers.goesThroughTenants())
	if err != nil {
		return err
	}
	defer dbs.close()
	closeComponents, err := addComponents(a, cfg, tenants, dbs, checker, workers, version)
	if err != nil {
		return err
	}
	defer closeComponents()
	return a.Run(ctx)
}

type databases struct {
	api   *postgres.DB
	jobs  *postgres.DB
	pools []*pgxpool.Pool
}

// openDatabases opens the API's pool when the process serves the API or ingests, and the jobs pool when it runs the
// workers that go through every tenant, on a role of its own (ADR 07).
func openDatabases(ctx context.Context, a *app.App, cfg Config, needsAPI, needsJobs bool) (databases, error) {
	var dbs databases
	if needsAPI {
		pool, err := postgres.NewPool(ctx, cfg.Database)
		if err != nil {
			return dbs, err
		}
		dbs.pools = append(dbs.pools, pool)
		a.AddReadinessCheck("postgres", postgres.NewReadinessCheck(pool))
		dbs.api = newDB(pool, cfg)
	}
	if !needsJobs {
		return dbs, nil
	}
	if err := dbs.openJobs(ctx, a, cfg); err != nil {
		dbs.close()
		return databases{}, err
	}
	return dbs, nil
}

func (d *databases) openJobs(ctx context.Context, a *app.App, cfg Config) error {
	if cfg.JobsDatabaseURL == "" {
		return errors.New("NAGARE_JOBS_DATABASE_URL is required to run the dispatch, cleanup and relay workers")
	}
	if cfg.JobsDatabaseURL == cfg.Database.URL {
		return errors.New("NAGARE_JOBS_DATABASE_URL must use a role of its own, not the one of DATABASE_URL")
	}
	jobsCfg := cfg.Database
	jobsCfg.URL = cfg.JobsDatabaseURL
	pool, err := postgres.NewPool(ctx, jobsCfg)
	if err != nil {
		return err
	}
	d.pools = append(d.pools, pool)
	a.AddReadinessCheck("postgres-jobs", postgres.NewReadinessCheck(pool))
	d.jobs = newDB(pool, cfg)
	return nil
}

func (d databases) close() {
	for _, pool := range d.pools {
		pool.Close()
	}
}

func newDB(pool *pgxpool.Pool, cfg Config) *postgres.DB {
	return postgres.NewDB(pool, postgres.WithSchema(cfg.Schema, schemaSuffix))
}

func addComponents(a *app.App, cfg Config, tenants tenantSource, dbs databases, checker *license.Checker, workers Workers, version string) (func(), error) {
	closeAPI := func() {}
	policy, err := egress.NewPolicy(cfg.EgressDenyCIDRs, cfg.EgressAllowCIDRs)
	if err != nil {
		return closeAPI, err
	}
	var cipher domain.SecretCipher
	if a.RunMode().RunsAPI() || workers.Dispatch || workers.Cleanup {
		if cipher, err = buildCipher(context.Background(), cfg, os.LookupEnv); err != nil {
			return closeAPI, err
		}
	}
	if a.RunMode().RunsAPI() {
		if closeAPI, err = addAPI(a, cfg, tenants.registry, dbs.api, cipher, policy, checker); err != nil {
			return func() {}, err
		}
	}
	if !a.RunMode().RunsWorker() {
		return closeAPI, nil
	}
	closeWorkers, err := addWorkers(a, cfg, tenants, dbs, cipher, policy, workers, version)
	if err != nil {
		closeAPI()
		return func() {}, err
	}
	return func() { closeWorkers(); closeAPI() }, nil
}

func parseWorkerSelection(cfg Config, runsWorker bool) (Workers, error) {
	if !runsWorker {
		return Workers{}, nil
	}
	return ParseWorkers(cfg.Workers)
}

func buildCipher(ctx context.Context, cfg Config, lookup func(string) (string, bool)) (domain.SecretCipher, error) {
	keysCfg, err := keys.ConfigFromLookup(lookup)
	if err != nil {
		return nil, err
	}
	if keysCfg.CipherKey == "" {
		keysCfg.CipherKey = keyport.DefaultCipherKey
	}
	port, err := keys.Open(ctx, keysCfg, keyslocal.Factory{}, vaulttransit.Factory{})
	if err != nil {
		return nil, err
	}
	legacy, err := buildLegacyReaders(cfg)
	if err != nil {
		return nil, err
	}
	return keyport.NewCipher(port.Cipher(), legacy), nil
}

func buildLegacyReaders(cfg Config) (map[string]keyport.LegacyReader, error) {
	legacy := map[string]keyport.LegacyReader{}
	if cfg.Vault.Address != "" {
		transit, err := vault.NewTransitCipher(cfg.Vault)
		if err != nil {
			return nil, err
		}
		legacy["vault:"] = transit
	}
	if cfg.LocalKey.KeyFile != "" {
		local, err := localkey.NewCipherFromConfig(cfg.LocalKey)
		if err != nil {
			return nil, err
		}
		legacy["local:"] = local
	}
	return legacy, nil
}

func addAPI(a *app.App, cfg Config, tenants *tenantregistry.Registry, db *postgres.DB, cipher domain.SecretCipher, guard domain.URLGuard, checker *license.Checker) (func(), error) {
	docsMode, err := httpkit.ParseDocsMode(cfg.APIDocsMode)
	if err != nil {
		return func() {}, err
	}
	gate, err := NewTenantGate(tenants)
	if err != nil {
		return func() {}, err
	}
	verifier, keys, err := buildVerifier(cfg.Auth, a.Logger())
	if err != nil {
		return func() {}, err
	}
	if err = addKeyRotationWatcher(a, cfg.AuthRotationBrokers, keys); err != nil {
		return func() {}, err
	}
	routes, err := NewWebhookRoutes(db, cipher, guard, checker, tenantcontracts.NewContracts(tenants), cfg, a.Logger())
	if err != nil {
		return func() {}, err
	}
	recorder, err := addAccessRecorder(a, cfg, tenants)
	if err != nil {
		return func() {}, err
	}
	rateLimit, closeLimiter, err := NewRateLimit(cfg.RateLimit, a.Logger())
	if err != nil {
		return func() {}, err
	}
	router, err := NewAPIRouter(APIRouterConfig{
		Routes: routes, Verifier: verifier, Resolver: gate, RateLimit: rateLimit, AccessRecorder: recorder, DocsMode: docsMode, Logger: a.Logger(),
	})
	if err != nil {
		closeLimiter()
		return func() {}, err
	}
	a.AddHTTPAPI("http-api", router)
	return closeLimiter, nil
}

func addWorkers(a *app.App, cfg Config, tenants tenantSource, dbs databases, cipher domain.SecretCipher, policy *egress.Policy, workers Workers, version string) (func(), error) {
	closeWorkers := func() {}
	if workers.Ingest && len(cfg.KafkaBrokers) == 0 {
		return closeWorkers, errors.New("KAFKA_BROKERS is required to run the ingest worker")
	}
	if workers.Ingest {
		ingest, err := NewIngestConsumer(dbs.api, tenants.registry, tenants.waitLoaded, cfg, a.Logger())
		if err != nil {
			return closeWorkers, err
		}
		a.AddWorker(ingest)
	}
	loops, err := buildTenantLoops(a, cfg, dbs, cipher, policy, tenants.registry, workers, version)
	if err != nil {
		return closeWorkers, err
	}
	if workers.Relay {
		producer, err := NewProducer(cfg.KafkaBrokers)
		if err != nil {
			return closeWorkers, err
		}
		closeWorkers = producer.Close
		loops.add(NewRelayLoop(dbs.jobs, producer, a.Logger()))
	}
	if loops.isEmpty() {
		return closeWorkers, nil
	}
	a.AddWorker(newTenantSupervisor(tenantSupervisorConfig{
		tenants: tenants.registry, waitLoaded: tenants.waitLoaded, isOn: extensionSwitches{registry: tenants.registry, clock: clock.System()}.isNagareOn,
		loops: loops, scan: cfg.TenantScanInterval, logger: a.Logger(),
	}))
	return closeWorkers, nil
}

func buildTenantLoops(a *app.App, cfg Config, dbs databases, cipher domain.SecretCipher, policy *egress.Policy, reg *tenantregistry.Registry, workers Workers, version string) (tenantLoopSet, error) {
	var loops tenantLoopSet
	if workers.Dispatch {
		if cfg.DispatchConcurrency <= 0 {
			return loops, errors.New("NAGARE_DISPATCH_CONCURRENCY must be positive")
		}
		slots := make(chan struct{}, cfg.DispatchConcurrency)
		loop, err := NewDispatchLoop(dbs.jobs, cipher, NewSender(policy, cfg), reg, slots, cfg, "kumi-nagare/"+version, a.Logger())
		if err != nil {
			return loops, err
		}
		loops.active = append(loops.active, loop)
	}
	if workers.Cleanup {
		loop, err := NewCleanupLoop(dbs.jobs, cfg, a.Logger())
		if err != nil {
			return loops, err
		}
		idle, err := NewIdleCleanupLoop(dbs.jobs, reg, cfg, a.Logger())
		if err != nil {
			return loops, err
		}
		loops.active, loops.idle = append(loops.active, loop), append(loops.idle, idle)
		loops.add(NewRewrapLoop(dbs.jobs, cipher, cfg, a.Logger()))
	}
	return loops, nil
}

// addAccessRecorder records the accesses the read policy keeps as log records for the audit trail (ADR 23). With
// AUDIT_ACCESS_READS=kiroku the policy is Kiroku's settings topic, whose watcher runs with the API and gates readiness.
func addAccessRecorder(a *app.App, cfg Config, reg *tenantregistry.Registry) (*accessaudit.Recorder, error) {
	source, watcher, err := accessaudit.NewSource(cfg.AccessAudit, cfg.KafkaBrokers, a.Logger())
	if err != nil {
		return nil, err
	}
	if watcher != nil {
		a.AddAPI(watcher)
		a.AddReadinessCheck(watcher.Name(), watcher.Ready)
	}
	a.Logger().Info("recording accesses for the audit trail", "access_reads", string(cfg.AccessAudit.AccessReads))
	return newAccessRecorder(source, extensionSwitches{registry: reg, clock: clock.System()}, a.Logger())
}

// newAccessRecorder records nothing of a tenant without Kiroku, not even a denial (ADR 41 section 4).
func newAccessRecorder(source accessaudit.PolicySource, switches extensionSwitches, logger *slog.Logger) (*accessaudit.Recorder, error) {
	return accessaudit.NewRecorder(accessaudit.RecorderConfig{Product: moduleName, Source: source, Enabled: switches.recordsAccesses, Logger: logger})
}

func buildVerifier(cfg auth.Config, logger *slog.Logger) (*auth.Verifier, *auth.RemoteKeySet, error) {
	if err := cfg.Validate(); err != nil {
		return nil, nil, fmt.Errorf("token validation: %w", err)
	}
	keys := auth.NewRemoteKeySet(cfg.JWKSURL, auth.WithRefresh(cfg.JWKSRefreshEvery, cfg.JWKSMinRefreshWait))
	verifier, err := auth.NewVerifier(keys, cfg.Issuer, cfg.Audience, cfg.Leeway)
	if err != nil {
		return nil, nil, fmt.Errorf("token validation: %w", err)
	}
	logger.Info("validating tokens against jwks", "jwks_url", cfg.JWKSURL, "issuer", cfg.Issuer, "audience", cfg.Audience)
	return verifier, keys, nil
}

// addKeyRotationWatcher refreshes the JWKS as soon as Kagi announces a rotation; without it, a new kid is fetched on first sight.
func addKeyRotationWatcher(a *app.App, brokers []string, keys rotation.Refresher) error {
	if len(brokers) == 0 {
		return nil
	}
	watcher, err := rotation.NewWatcher(rotation.WatcherConfig{Brokers: brokers, Logger: a.Logger()}, keys)
	if err != nil {
		return fmt.Errorf("key rotation watcher: %w", err)
	}
	a.AddAPI(watcher)
	return nil
}
