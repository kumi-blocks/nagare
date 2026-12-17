package bootstrap

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	tenantregistry "github.com/kumi-blocks/libs/kumi-tenancy/go/registry"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"
)

func applyTenant(t *testing.T, reg *tenantregistry.Registry, status tenancy.Status) tenancy.Tenant {
	t.Helper()
	tenant := tenancy.Tenant{ID: ids.NewV7(), Status: status}
	reg.Apply(tenantregistry.Record{TenantID: tenant.ID, Version: 1, Status: status, Products: map[string]tenancy.Entitlement{productName: {}}})
	return tenant
}

func TestTenantSupervisorRunsEveryRegisteredTenantUntilItLeavesTheRegistry(t *testing.T) {
	reg := tenantregistry.New()
	kept := applyTenant(t, reg, tenancy.StatusActive)
	removed := applyTenant(t, reg, tenancy.StatusSuspended)
	var running sync.Map
	loop := TenantLoop{Name: "probe", Interval: 5 * time.Millisecond, Run: func(ctx context.Context) error {
		tenant, _ := tenancy.FromContext(ctx)
		counter, _ := running.LoadOrStore(tenant.ID, new(atomic.Int64))
		counter.(*atomic.Int64).Add(1)
		return nil
	}}
	supervisor := newTenantSupervisor(reg, []TenantLoop{loop}, 10*time.Millisecond, slog.New(slog.DiscardHandler))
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
	reg.Remove(removed.ID)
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
