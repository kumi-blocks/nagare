package bootstrap

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-runtime/go/app"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"
)

const tenantLoopsName = "tenant-loops"

type tenantLister interface {
	ListTenants(ctx context.Context) ([]tenancy.Tenant, error)
}

// TenantLoop is a polling loop that runs once per tenant, with the tenant in its context.
type TenantLoop struct {
	Name     string
	Interval time.Duration
	Run      func(ctx context.Context) error
}

// tenantSupervisor runs the dispatch and cleanup loops once per tenant. It starts them for every tenant that
// shows up in the registry later, so a tenant provisioned at runtime gets its webhooks without a restart, and stops
// them for a tenant that leaves it.
type tenantSupervisor struct {
	tenants tenantLister
	loops   []TenantLoop
	scan    time.Duration
	logger  *slog.Logger

	running map[ids.UUID]context.CancelFunc
}

func newTenantSupervisor(tenants tenantLister, loops []TenantLoop, scan time.Duration, logger *slog.Logger) *tenantSupervisor {
	return &tenantSupervisor{tenants: tenants, loops: loops, scan: scan, logger: logger.With("component", tenantLoopsName), running: map[ids.UUID]context.CancelFunc{}}
}

func (s *tenantSupervisor) Name() string { return tenantLoopsName }

func (s *tenantSupervisor) Run(ctx context.Context) error {
	var wg sync.WaitGroup
	defer wg.Wait()
	ticker := time.NewTicker(s.scan)
	defer ticker.Stop()
	for {
		s.syncTenantLoops(ctx, &wg)
		select {
		case <-ctx.Done():
			s.stopAll()
			return nil
		case <-ticker.C:
		}
	}
}

func (s *tenantSupervisor) syncTenantLoops(ctx context.Context, wg *sync.WaitGroup) {
	tenants, err := s.tenants.ListTenants(ctx)
	if err != nil {
		if ctx.Err() == nil {
			s.logger.WarnContext(ctx, "list tenants failed", "error", err)
		}
		return
	}
	listed := make(map[ids.UUID]bool, len(tenants))
	for _, tenant := range tenants {
		listed[tenant.ID] = true
		if _, ok := s.running[tenant.ID]; ok {
			continue
		}
		tenantCtx, cancel := context.WithCancel(tenancy.WithTenant(ctx, tenant))
		s.running[tenant.ID] = cancel
		for _, l := range s.loops {
			loop := app.NewPollingLoop(l.Name+"-"+tenant.Resources.Schema, l.Interval, s.logger, l.Run)
			wg.Go(func() {
				if err := loop.Run(tenantCtx); err != nil {
					s.logger.ErrorContext(ctx, "tenant loop stopped", "loop", l.Name, "tenant_id", tenant.ID.String(), "error", err)
				}
			})
		}
		s.logger.InfoContext(ctx, "tenant loops started", "tenant_id", tenant.ID.String(), "db_schema", tenant.Resources.Schema)
	}
	for id, cancel := range s.running {
		if listed[id] {
			continue
		}
		cancel()
		delete(s.running, id)
		s.logger.InfoContext(ctx, "tenant loops stopped", "tenant_id", id.String())
	}
}

func (s *tenantSupervisor) stopAll() {
	for id, cancel := range s.running {
		cancel()
		delete(s.running, id)
	}
}
