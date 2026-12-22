package bootstrap

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/clock"
	tenantregistry "github.com/kumi-blocks/libs/kumi-tenancy/go/registry"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"
)

// loopCounter counts the runs of a loop per tenant.
type loopCounter struct{ byTenant sync.Map }

func (c *loopCounter) add(ctx context.Context) {
	tenant, _ := tenancy.FromContext(ctx)
	counter, _ := c.byTenant.LoadOrStore(tenant.ID, new(atomic.Int64))
	counter.(*atomic.Int64).Add(1)
}

func (c *loopCounter) count(tenant tenancy.Tenant) int64 {
	counter, ok := c.byTenant.Load(tenant.ID)
	if !ok {
		return 0
	}
	return counter.(*atomic.Int64).Load()
}

func (c *loopCounter) buildLoop(interval time.Duration) TenantLoop {
	return TenantLoop{Name: "probe", Interval: interval, Run: func(ctx context.Context) error { c.add(ctx); return nil }}
}

func startSupervisor(t *testing.T, reg *tenantregistry.Registry, clk clock.Clock, waitLoaded func(ctx context.Context) error, loops tenantLoopSet) {
	t.Helper()
	if waitLoaded == nil {
		waitLoaded = func(context.Context) error { return nil }
	}
	supervisor := newTenantSupervisor(tenantSupervisorConfig{
		tenants: reg, waitLoaded: waitLoaded, isOn: extensionSwitches{registry: reg, clock: clk}.isNagareOn,
		loops: loops, scan: 5 * time.Millisecond, logger: slog.New(slog.DiscardHandler),
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = supervisor.Run(ctx)
	}()
	t.Cleanup(func() { cancel(); <-done })
}

func checkStopped(t *testing.T, what string, count func() int64) {
	t.Helper()
	time.Sleep(30 * time.Millisecond)
	before := count()
	time.Sleep(50 * time.Millisecond)
	if got := count(); got != before {
		t.Errorf("%s ran %d more times", what, got-before)
	}
}

func TestTenantSupervisorRunsATenantUntilItLeavesTheRegistry(t *testing.T) {
	reg := tenantregistry.New()
	on := map[string]tenantregistry.Extension{moduleName: {AlwaysOn: true}}
	kept, removed := applyRecord(reg, tenancy.KindSaaS, on), applyRecord(reg, tenancy.KindSaaS, on)
	var active loopCounter
	startSupervisor(t, reg, clock.System(), nil, tenantLoopSet{active: []TenantLoop{active.buildLoop(time.Millisecond)}})
	waitUntil(t, func() bool { return active.count(kept) > 0 && active.count(removed) > 0 })
	reg.Remove(removed.ID)
	checkStopped(t, "the removed tenant", func() int64 { return active.count(removed) })
	keptAt := active.count(kept)
	waitUntil(t, func() bool { return active.count(kept) > keptAt })
}

func TestTenantSupervisorRunsNothingForByocAndPlatformTenants(t *testing.T) {
	reg := tenantregistry.New()
	always := map[string]tenantregistry.Extension{auditExtension: {AlwaysOn: true}, moduleName: {AlwaysOn: true}}
	saas := applyRecord(reg, tenancy.KindSaaS, always)
	byoc, platform := applyRecord(reg, tenancy.KindBYOC, always), applyRecord(reg, tenancy.KindPlatform, always)
	var loops loopCounter
	loop := loops.buildLoop(time.Millisecond)
	startSupervisor(t, reg, clock.System(), nil, tenantLoopSet{active: []TenantLoop{loop}, idle: []TenantLoop{loop}})
	waitUntil(t, func() bool { return loops.count(saas) > 5 })
	if loops.count(byoc) != 0 || loops.count(platform) != 0 {
		t.Errorf("byoc ran %d times and platform %d, want none", loops.count(byoc), loops.count(platform))
	}
}

func TestTenantSupervisorSwapsTheLoopsAtTheInstantOfTheSwitch(t *testing.T) {
	reg := tenantregistry.New()
	tenant := applyRecord(reg, tenancy.KindSaaS, nagareWindows())
	clk := clock.NewFake(turnedOff.Add(-2 * time.Minute))
	var active, idle loopCounter
	var set tenantLoopSet
	set.add(idle.buildLoop(time.Millisecond))
	set.active = []TenantLoop{active.buildLoop(time.Millisecond)}
	startSupervisor(t, reg, clk, nil, set)

	waitUntil(t, func() bool { return active.count(tenant) > 5 })
	if idle.count(tenant) != 0 {
		t.Fatal("the idle loops ran in the 2 minutes before Nagare is off")
	}
	clk.Set(turnedOff)
	waitUntil(t, func() bool { return idle.count(tenant) == 1 })
	checkStopped(t, "the active loop of a tenant with Nagare off", func() int64 { return active.count(tenant) })
	if got := idle.count(tenant); got != 1 {
		t.Errorf("the idle loop ran %d times, want one now and the next in an hour", got)
	}
	stoppedAt := active.count(tenant)
	clk.Set(turnedBack)
	waitUntil(t, func() bool { return active.count(tenant) > stoppedAt })
	if got := idle.count(tenant); got != 1 {
		t.Errorf("the idle loop ran %d times after Nagare was on again", got)
	}
}

func TestTurningNagareOffLetsTheSendInProgressEndBeforeTheIdleLoops(t *testing.T) {
	reg := tenantregistry.New()
	applyRecord(reg, tenancy.KindSaaS, nagareWindows())
	clk := clock.NewFake(turnedOff.Add(-time.Minute))
	sending, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	var interrupted, sent, idleBeforeSent atomic.Bool
	idleRan := make(chan struct{})
	startSupervisor(t, reg, clk, nil, tenantLoopSet{
		active: []TenantLoop{{Name: "send", Interval: time.Millisecond, Run: func(ctx context.Context) error {
			once.Do(func() { close(sending) })
			<-release
			interrupted.Store(ctx.Err() != nil)
			sent.Store(true)
			return nil
		}}},
		idle: []TenantLoop{{Name: "end", Interval: time.Hour, Run: func(context.Context) error {
			idleBeforeSent.Store(!sent.Load())
			close(idleRan)
			return nil
		}}},
	})
	<-sending
	clk.Set(turnedOff)
	time.Sleep(30 * time.Millisecond)
	close(release)
	<-idleRan
	if interrupted.Load() || idleBeforeSent.Load() {
		t.Errorf("send interrupted = %v, idle loops before the send ended = %v", interrupted.Load(), idleBeforeSent.Load())
	}
}

func TestTenantSupervisorWaitsForTheRegistryToLoad(t *testing.T) {
	reg := tenantregistry.New()
	tenant := applyRecord(reg, tenancy.KindSaaS, map[string]tenantregistry.Extension{moduleName: {}})
	loaded := make(chan struct{})
	var active, idle loopCounter
	startSupervisor(t, reg, clock.System(), func(ctx context.Context) error {
		select {
		case <-loaded:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}, tenantLoopSet{active: []TenantLoop{active.buildLoop(time.Millisecond)}, idle: []TenantLoop{idle.buildLoop(time.Hour)}})
	time.Sleep(30 * time.Millisecond)
	reg.Apply(tenantregistry.Record{TenantID: tenant.ID, Version: 2, Status: tenancy.StatusActive,
		Extensions: map[string]tenantregistry.Extension{moduleName: {AlwaysOn: true}}})
	close(loaded)
	waitUntil(t, func() bool { return active.count(tenant) > 0 })
	if idle.count(tenant) != 0 {
		t.Error("the idle loops ran on a version of the tenant from the middle of the load")
	}
}

func waitUntil(t *testing.T, done func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !done() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met in 2s")
		}
		time.Sleep(5 * time.Millisecond)
	}
}
