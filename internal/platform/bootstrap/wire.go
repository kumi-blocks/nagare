package bootstrap

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"

	"github.com/kumi-blocks/libs/kumi-auth/go/auth"
	"github.com/kumi-blocks/libs/kumi-auth/go/rotation"
	"github.com/kumi-blocks/libs/kumi-keys/go/keys"
	keyslocal "github.com/kumi-blocks/libs/kumi-keys/go/keys/localkey"
	"github.com/kumi-blocks/libs/kumi-keys/go/keys/vaulttransit"
	"github.com/kumi-blocks/libs/kumi-runtime/go/app"
	"github.com/kumi-blocks/libs/kumi-runtime/go/config"
	"github.com/kumi-blocks/libs/kumi-store/go/postgres"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"

	"github.com/kumi-blocks/nagare/internal/platform/httpkit"
	"github.com/kumi-blocks/nagare/internal/webhooks/adapters/egress"
	"github.com/kumi-blocks/nagare/internal/webhooks/adapters/keyport"
	"github.com/kumi-blocks/nagare/internal/webhooks/adapters/localkey"
	"github.com/kumi-blocks/nagare/internal/webhooks/adapters/vault"
	"github.com/kumi-blocks/nagare/internal/webhooks/domain"
)

const (
	serviceName = "platform-nagare"
	eventSource = "/nagare"
)

func Run(ctx context.Context, version string) error {
	a, err := app.New(ctx, app.Options{ServiceName: serviceName, Version: version})
	if err != nil {
		return err
	}
	cfg, err := config.Load[Config]()
	if err != nil {
		return err
	}
	if err = checkDeliveryConfig(cfg); err != nil {
		return err
	}
	workers, err := parseWorkerSelection(cfg, a.RunMode().RunsWorker())
	if err != nil {
		return err
	}
	resolver, err := buildResolver(cfg, a.Logger())
	if err != nil {
		return err
	}
	if err = addTenantWatcher(a, cfg, resolver); err != nil {
		return err
	}
	db, closeDB, err := openDatabase(ctx, a, cfg, a.RunMode().RunsAPI() || workers.needsDatabase())
	if err != nil {
		return err
	}
	defer closeDB()
	if err = addComponents(a, cfg, resolver, db, workers, version); err != nil {
		return err
	}
	return a.Run(ctx)
}

func openDatabase(ctx context.Context, a *app.App, cfg Config, needed bool) (*postgres.DB, func(), error) {
	if !needed {
		return nil, func() {}, nil
	}
	pool, err := postgres.NewPool(ctx, cfg.Database)
	if err != nil {
		return nil, nil, err
	}
	a.AddReadinessCheck("postgres", postgres.NewReadinessCheck(pool))
	return postgres.NewDB(pool, postgres.WithSchemaSuffixes(schemaSuffix)), pool.Close, nil
}

func addComponents(a *app.App, cfg Config, resolver tenancy.Resolver, db *postgres.DB, workers Workers, version string) error {
	policy, err := egress.NewPolicy(cfg.EgressDenyCIDRs, cfg.EgressAllowCIDRs)
	if err != nil {
		return err
	}
	var cipher domain.SecretCipher
	if a.RunMode().RunsAPI() || workers.Dispatch || workers.Cleanup {
		if cipher, err = buildCipher(context.Background(), cfg, os.LookupEnv); err != nil {
			return err
		}
	}
	if a.RunMode().RunsAPI() {
		if err = addAPI(a, cfg, resolver, db, cipher, policy); err != nil {
			return err
		}
	}
	if !a.RunMode().RunsWorker() {
		return nil
	}
	return addWorkers(a, cfg, resolver, db, cipher, policy, workers, version)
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

func addAPI(a *app.App, cfg Config, resolver tenancy.Resolver, db *postgres.DB, cipher domain.SecretCipher, guard domain.URLGuard) error {
	admitted, err := addTenantAdmission(a, cfg, resolver)
	if err != nil {
		return err
	}
	authenticate, keys, err := buildAuthentication(cfg.Auth, admitted, a.Logger())
	if err != nil {
		return err
	}
	if err = addKeyRotationWatcher(a, cfg.AuthRotationBrokers, keys); err != nil {
		return err
	}
	routes, err := NewWebhookRoutes(db, cipher, guard, cfg, a.Logger())
	if err != nil {
		return err
	}
	a.AddHTTPAPI("http-api", httpkit.NewRouter(a.Logger(), authenticate, routes))
	return nil
}

func addWorkers(a *app.App, cfg Config, resolver tenancy.Resolver, db *postgres.DB, cipher domain.SecretCipher, policy *egress.Policy, workers Workers, version string) error {
	if (workers.Ingest || workers.Provisioner) && len(cfg.KafkaBrokers) == 0 {
		return errors.New("KAFKA_BROKERS is required to run the ingest and provisioner workers")
	}
	if workers.Provisioner {
		if err := addProvisioner(a, cfg); err != nil {
			return err
		}
	}
	if workers.Ingest {
		ingest, err := NewIngestConsumer(db, cfg, resolver, a.Logger())
		if err != nil {
			return err
		}
		a.AddWorker(ingest)
	}
	var loops []TenantLoop
	if workers.Dispatch {
		if cfg.DispatchConcurrency <= 0 {
			return errors.New("NAGARE_DISPATCH_CONCURRENCY must be positive")
		}
		slots := make(chan struct{}, cfg.DispatchConcurrency)
		loop, err := NewDispatchLoop(db, cipher, NewSender(policy, cfg), slots, cfg, "kumi-nagare/"+version, a.Logger())
		if err != nil {
			return err
		}
		loops = append(loops, loop)
	}
	if workers.Cleanup {
		loop, err := NewCleanupLoop(db, cfg, a.Logger())
		if err != nil {
			return err
		}
		loops = append(loops, loop, NewRewrapLoop(db, cipher, cfg, a.Logger()))
	}
	if len(loops) == 0 {
		return nil
	}
	tenants, err := buildRegistry(cfg, cfg.Database.URL)
	if err != nil {
		return err
	}
	a.AddWorker(newTenantSupervisor(tenants, loops, cfg.TenantScanInterval, a.Logger()))
	return nil
}

func buildAuthentication(cfg auth.Config, resolver tenancy.Resolver, logger *slog.Logger) (func(http.Handler) http.Handler, *auth.RemoteKeySet, error) {
	if err := cfg.Validate(); err != nil {
		return nil, nil, fmt.Errorf("token validation: %w", err)
	}
	keys := auth.NewRemoteKeySet(cfg.JWKSURL, auth.WithRefresh(cfg.JWKSRefreshEvery, cfg.JWKSMinRefreshWait))
	verifier, err := auth.NewVerifier(keys, cfg.Issuer, cfg.Audience, cfg.Leeway)
	if err != nil {
		return nil, nil, fmt.Errorf("token validation: %w", err)
	}
	logger.Info("validating tokens against jwks", "jwks_url", cfg.JWKSURL, "issuer", cfg.Issuer, "audience", cfg.Audience)
	authenticate, err := httpkit.NewAuthentication(verifier, resolver, logger)
	return authenticate, keys, err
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
