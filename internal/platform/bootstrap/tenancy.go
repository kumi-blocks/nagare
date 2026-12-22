package bootstrap

import (
	"context"
	"log/slog"

	"github.com/kumi-blocks/libs/kumi-license/go/license"
	"github.com/kumi-blocks/libs/kumi-runtime/go/app"
	tenantregistry "github.com/kumi-blocks/libs/kumi-tenancy/go/registry"
)

// tenantSource is the registry of the process and the wait for its first load.
type tenantSource struct {
	registry   *tenantregistry.Registry
	waitLoaded func(ctx context.Context) error
}

// BuildTenantRegistry loads the tenant registry from TENANCY_FEED (ADR 13, ADR 21): the API admits a tenant by it and
// the workers go through the tenants it holds. The license decides which feed is accepted, and a tenants file has to be
// the one the license was issued with (ADR 39 section 2).
func BuildTenantRegistry(cfg Config, checker *license.Checker, logger *slog.Logger) (*tenantregistry.Registry, tenantregistry.Feed, error) {
	if err := checker.RequireRegistryMode(cfg.Registry.Feed == tenantregistry.FeedFile); err != nil {
		return nil, nil, err
	}
	reg := tenantregistry.New()
	feed, err := tenantregistry.NewFeed(cfg.Registry, reg, cfg.KafkaBrokers, logger, tenantregistry.WithFileVerifier(checker.VerifyRegistry))
	if err != nil {
		return nil, nil, err
	}
	logger.Info("reading tenants from the tenant registry", "feed", cfg.Registry.Feed, "extension", moduleName)
	return reg, feed, nil
}

// addTenantRegistry builds the registry once per process and runs its feed with the API, or with the workers when
// the process serves no API.
func addTenantRegistry(a *app.App, cfg Config, checker *license.Checker) (tenantSource, error) {
	reg, feed, err := BuildTenantRegistry(cfg, checker, a.Logger())
	if err != nil {
		return tenantSource{}, err
	}
	if a.RunMode().RunsAPI() {
		a.AddAPI(feed)
	} else {
		a.AddWorker(feed)
	}
	a.AddReadinessCheck("tenant-registry", feed.Ready)
	return tenantSource{registry: reg, waitLoaded: feed.WaitLoaded}, nil
}

// NewTenantGate is the request resolver: it admits only active tenants with nagare on (ADR 21 section 3, ADR 41).
func NewTenantGate(reg *tenantregistry.Registry) (*tenantregistry.Gate, error) {
	return tenantregistry.NewExtensionGate(reg, moduleName)
}
