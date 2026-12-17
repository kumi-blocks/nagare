package bootstrap

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"
)

type fakeTenantLister struct {
	mu      sync.Mutex
	tenants []tenancy.Tenant
}

func (f *fakeTenantLister) ListTenants(context.Context) ([]tenancy.Tenant, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]tenancy.Tenant(nil), f.tenants...), nil
}

func (f *fakeTenantLister) setTenants(tenants ...tenancy.Tenant) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.tenants = tenants
}

func TestTenantSupervisorStopsTheLoopsOfATenantThatLeavesTheRegistry(t *testing.T) {
	kept := tenancy.Tenant{ID: ids.NewV7(), Resources: tenancy.Resources{Schema: "kept"}}
	removed := tenancy.Tenant{ID: ids.NewV7(), Resources: tenancy.Resources{Schema: "removed"}}
	lister := &fakeTenantLister{tenants: []tenancy.Tenant{kept, removed}}
	var running sync.Map
	loop := TenantLoop{Name: "probe", Interval: 5 * time.Millisecond, Run: func(ctx context.Context) error {
		tenant, _ := tenancy.FromContext(ctx)
		counter, _ := running.LoadOrStore(tenant.ID, new(atomic.Int64))
		counter.(*atomic.Int64).Add(1)
		return nil
	}}
	supervisor := newTenantSupervisor(lister, []TenantLoop{loop}, 10*time.Millisecond, slog.New(slog.DiscardHandler))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = supervisor.Run(ctx)
	}()
	defer func() { cancel(); <-done }()

	countRuns := func(id ids.UUID) int64 {
		counter, ok := running.Load(id)
		if !ok {
			return 0
		}
		return counter.(*atomic.Int64).Load()
	}
	waitUntil(t, func() bool { return countRuns(kept.ID) > 0 && countRuns(removed.ID) > 0 })
	lister.setTenants(kept)
	time.Sleep(50 * time.Millisecond)
	stoppedAt := countRuns(removed.ID)
	keptAt := countRuns(kept.ID)
	time.Sleep(50 * time.Millisecond)
	if got := countRuns(removed.ID); got != stoppedAt {
		t.Errorf("removed tenant ran %d more times after leaving the registry", got-stoppedAt)
	}
	if countRuns(kept.ID) == keptAt {
		t.Error("the kept tenant stopped running")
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
