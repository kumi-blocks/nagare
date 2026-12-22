package bootstrap

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-runtime/go/app"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"
	"go.opentelemetry.io/otel/trace"
)

const (
	tenantLoopsName = "tenant-loops"
	idleInterval    = time.Hour
)

type tenantLister interface {
	ListTenants() []tenancy.Tenant
}

// TenantLoop is a polling loop that runs once per tenant, with the tenant in its context.
type TenantLoop struct {
	Name     string
	Interval time.Duration
	Run      func(ctx context.Context) error
}

// tenantLoopSet is what runs for a tenant: active while it has Nagare on, idle while it has it off (ADR 41 section 4).
type tenantLoopSet struct {
	active []TenantLoop
	idle   []TenantLoop
}

// add runs l in both states: at its own interval while Nagare is on, and once an hour while it is off.
func (s *tenantLoopSet) add(l TenantLoop) {
	s.active = append(s.active, l)
	l.Interval = idleInterval
	s.idle = append(s.idle, l)
}

func (s tenantLoopSet) isEmpty() bool { return len(s.active)+len(s.idle) == 0 }

type tenantSupervisorConfig struct {
	tenants    tenantLister
	waitLoaded func(ctx context.Context) error
	isOn       func(tenantID ids.UUID) bool
	loops      tenantLoopSet
	scan       time.Duration
	logger     *slog.Logger
}

// tenantSupervisor runs the loops of each tenant of the tenant registry, in any status: a suspended tenant still has
// deliveries to finish (ADR 21 section 3). On every scan it starts them for a tenant that shows up, stops them for one
// that leaves, and swaps the active and the idle ones when the tenant turns Nagare on or off, since no event arrives at
// the instant of the switch. A byoc or platform tenant runs nothing here (ADR 41 section 7).
type tenantSupervisor struct {
	tenantSupervisorConfig
	running map[ids.UUID]*tenantRun
}

// tenantRun is the loops of one tenant. stop starts no other iteration and lets the current one end; abort cancels it.
type tenantRun struct {
	on    bool
	stop  context.CancelFunc
	abort context.CancelFunc
	done  chan struct{}
}

func newTenantSupervisor(cfg tenantSupervisorConfig) *tenantSupervisor {
	cfg.logger = cfg.logger.With("component", tenantLoopsName)
	return &tenantSupervisor{tenantSupervisorConfig: cfg, running: map[ids.UUID]*tenantRun{}}
}

func (s *tenantSupervisor) Name() string { return tenantLoopsName }

// Run waits for the first load of the registry: while it loads, an old version of a tenant can say that Nagare is off,
// and the idle loops would end its deliveries.
func (s *tenantSupervisor) Run(ctx context.Context) error {
	if err := s.waitLoaded(ctx); err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return err
	}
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
	tenants := s.tenants.ListTenants()
	listed := make(map[ids.UUID]bool, len(tenants))
	for _, tenant := range tenants {
		if tenant.Kind != tenancy.KindSaaS {
			continue
		}
		listed[tenant.ID] = true
		on, current := s.isOn(tenant.ID), s.running[tenant.ID]
		if current != nil && current.on == on {
			continue
		}
		s.running[tenant.ID] = s.startTenant(ctx, wg, tenant, on, current)
		s.logger.InfoContext(ctx, "tenant loops started", "tenant_id", tenant.ID.String(), "extension_on", on)
	}
	for id, run := range s.running {
		if listed[id] {
			continue
		}
		run.abort()
		delete(s.running, id)
		s.logger.InfoContext(ctx, "tenant loops stopped", "tenant_id", id.String())
	}
}

// startTenant starts the loops after the previous ones ended, so the idle loops find every delivery that was being sent
// already recorded.
func (s *tenantSupervisor) startTenant(ctx context.Context, wg *sync.WaitGroup, tenant tenancy.Tenant, on bool, previous *tenantRun) *tenantRun {
	loops := s.loops.idle
	if on {
		loops = s.loops.active
	}
	runCtx, abort := context.WithCancel(tenancy.WithTenant(ctx, tenant))
	pollCtx, stop := context.WithCancel(runCtx)
	run := &tenantRun{on: on, stop: stop, abort: abort, done: make(chan struct{})}
	wg.Go(func() {
		defer close(run.done)
		defer abort()
		previous.finish()
		var polling sync.WaitGroup
		for _, l := range loops {
			polling.Go(func() { s.pollTenant(pollCtx, runCtx, l, !on) })
		}
		polling.Wait()
	})
	return run
}

// finish waits for the loops of the previous state: the active ones end the iteration they are in, the idle ones are
// cut short.
func (r *tenantRun) finish() {
	if r == nil {
		return
	}
	if r.on {
		r.stop()
	} else {
		r.abort()
	}
	<-r.done
}

// pollTenant runs l until pollCtx ends. An idle loop also runs at once, because a polling loop waits its interval first
// and a process that restarts within the hour would never run it.
func (s *tenantSupervisor) pollTenant(pollCtx, runCtx context.Context, l TenantLoop, atOnce bool) {
	run := func(ctx context.Context) error {
		return l.Run(trace.ContextWithSpan(runCtx, trace.SpanFromContext(ctx)))
	}
	if atOnce && pollCtx.Err() == nil {
		if err := run(runCtx); err != nil && runCtx.Err() == nil {
			s.logger.ErrorContext(runCtx, "tenant loop failed", "loop", l.Name, "error", err)
		}
	}
	tenant, _ := tenancy.FromContext(runCtx)
	if err := app.NewPollingLoop(l.Name+"-"+tenant.ID.String(), l.Interval, s.logger, run).Run(pollCtx); err != nil {
		s.logger.ErrorContext(runCtx, "tenant loop stopped", "loop", l.Name, "tenant_id", tenant.ID.String(), "error", err)
	}
}

func (s *tenantSupervisor) stopAll() {
	for id, run := range s.running {
		run.abort()
		delete(s.running, id)
	}
}
