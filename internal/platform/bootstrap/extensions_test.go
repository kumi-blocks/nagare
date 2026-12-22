package bootstrap

import (
	"bytes"
	"context"
	"log/slog"
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/kumi-blocks/libs/kumi-auth/go/accessaudit"
	"github.com/kumi-blocks/libs/kumi-auth/go/auth"
	"github.com/kumi-blocks/libs/kumi-core/go/clock"
	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-events/go/cloudevent"
	"github.com/kumi-blocks/libs/kumi-store/go/outbox"
	tenantregistry "github.com/kumi-blocks/libs/kumi-tenancy/go/registry"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/kumi-blocks/nagare/internal/webhooks/domain"
)

var (
	turnedOn   = time.Date(2027, 1, 2, 10, 0, 0, 0, time.UTC)
	turnedOff  = turnedOn.Add(10 * 24 * time.Hour)
	turnedBack = turnedOff.Add(24 * time.Hour)
)

// nagareWindows is a tenant that turned Nagare on, off and on again.
func nagareWindows() map[string]tenantregistry.Extension {
	return map[string]tenantregistry.Extension{moduleName: {Windows: []tenantregistry.Window{{From: turnedOn, To: &turnedOff}, {From: turnedBack}}}}
}

func applyRecord(reg *tenantregistry.Registry, kind tenancy.Kind, extensions map[string]tenantregistry.Extension) tenancy.Tenant {
	rec := tenantregistry.Record{TenantID: ids.NewV7(), Version: 1, Status: tenancy.StatusActive, Kind: kind,
		Products: map[string]tenancy.Entitlement{"kura": {}}, Extensions: extensions}
	reg.Apply(rec)
	return tenancy.Tenant{ID: rec.TenantID, Kind: kind, Status: rec.Status}
}

func buildTransactionRecord(t *testing.T, tenantID ids.UUID, at time.Time) (*kgo.Record, ids.UUID) {
	t.Helper()
	id := ids.NewV7()
	record, err := cloudevent.BuildRecord("/kura", outbox.Message{
		ID: id, TenantID: tenantID, AggregateType: "transaction", AggregateID: id.String(), AggregateVersion: 1,
		EventType: "kura.transaction.created.v1", Topic: "kura.transaction.v1", Payload: []byte(`{}`), CreatedAt: at,
	})
	if err != nil {
		t.Fatal(err)
	}
	return record, id
}

func TestAnEventIsAdmittedOnInItsTimeAndNow(t *testing.T) {
	reg := tenantregistry.New()
	tenant := applyRecord(reg, tenancy.KindSaaS, nagareWindows())
	oldFormat := applyRecord(reg, tenancy.KindSaaS, nil)
	neverOn := applyRecord(reg, tenancy.KindSaaS, map[string]tenantregistry.Extension{moduleName: {}})
	byoc := applyRecord(reg, tenancy.KindBYOC, map[string]tenantregistry.Extension{auditExtension: {AlwaysOn: true}})
	const instant = time.Millisecond
	cases := map[string]struct {
		tenantID ids.UUID
		event    time.Time
		now      time.Time
		want     bool
	}{
		"on":                                     {tenant.ID, turnedOff.Add(-time.Hour), turnedOff.Add(-time.Hour), true},
		"the last instant before it is off":      {tenant.ID, turnedOff.Add(-instant), turnedOff.Add(-instant), true},
		"the instant it is off":                  {tenant.ID, turnedOff, turnedOff, false},
		"a late consumer, from before, off now":  {tenant.ID, turnedOff.Add(-instant), turnedOff.Add(time.Minute), false},
		"a late consumer, from before, on again": {tenant.ID, turnedOff.Add(-instant), turnedBack.Add(time.Minute), true},
		"of the period off, on again":            {tenant.ID, turnedBack.Add(-instant), turnedBack.Add(time.Minute), false},
		"the instant it is on again":             {tenant.ID, turnedBack, turnedBack, true},
		"never on":                               {neverOn.ID, turnedOn, turnedOn, false},
		"a byoc tenant":                          {byoc.ID, turnedOn, turnedOn, false},
		"a tenant the registry does not know":    {ids.NewV7(), turnedOff, turnedOff, true},
		"the format before the extensions":       {oldFormat.ID, turnedOff, turnedOff, true},
	}
	for name, c := range cases {
		record, _ := buildTransactionRecord(t, c.tenantID, c.event)
		switches := extensionSwitches{registry: reg, clock: clock.NewFake(c.now)}
		if got := switches.admitEvent(record); got != c.want {
			t.Errorf("%s: admitted = %v", name, got)
		}
		record.Topic = "platform-nagare-ingest.retry"
		if got := switches.admitEvent(record); got != c.want {
			t.Errorf("%s, replayed: admitted = %v", name, got)
		}
	}
}

func TestATenantWithoutKirokuHasNoAccessRecordedNotEvenADenial(t *testing.T) {
	reg := tenantregistry.New()
	with := applyRecord(reg, tenancy.KindSaaS, map[string]tenantregistry.Extension{auditExtension: {AlwaysOn: true}})
	without := applyRecord(reg, tenancy.KindSaaS, map[string]tenantregistry.Extension{auditExtension: {}, moduleName: {AlwaysOn: true}})
	var out bytes.Buffer
	recorder, err := newAccessRecorder(accessaudit.StaticSource{Policy: accessaudit.ReadsAll},
		extensionSwitches{registry: reg, clock: clock.System()}, slog.New(slog.NewTextHandler(&out, nil)))
	if err != nil {
		t.Fatal(err)
	}
	countRecords := func(tenantID ids.UUID) int {
		out.Reset()
		for _, status := range []int{http.StatusOK, http.StatusForbidden} {
			recorder.RecordAccess(context.Background(), auth.Access{Method: http.MethodGet, Status: status, Claims: auth.Claims{TenantID: tenantID}})
		}
		return bytes.Count(out.Bytes(), []byte("\n"))
	}
	for name, c := range map[string]struct {
		tenantID ids.UUID
		want     int
	}{"kiroku on": {with.ID, 2}, "kiroku off": {without.ID, 0}, "unknown tenant": {ids.NewV7(), 2}} {
		if got := countRecords(c.tenantID); got != c.want {
			t.Errorf("%s: %d accesses recorded, want %d", name, got, c.want)
		}
	}
}

func TestTheDispatchAsksTheSwitchBeforeEveryBatch(t *testing.T) {
	reg := tenantregistry.New()
	off := applyRecord(reg, tenancy.KindSaaS, map[string]tenantregistry.Extension{moduleName: {}})
	loop, err := NewDispatchLoop(nil, nil, nil, reg, make(chan struct{}, 1), Config{}, "test", slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	if err := loop.Run(tenancy.WithTenant(context.Background(), off)); err != nil {
		t.Fatalf("the dispatch of a tenant with Nagare off touched the database: %v", err)
	}
}

// deliveryLog names the calls the cleanup makes, in order.
type deliveryLog struct {
	domain.DeliveryRepository
	calls []string
}

func (l *deliveryLog) EndPendingDeliveries(_ context.Context, _ time.Time, reason string) (int, error) {
	l.calls = append(l.calls, "end: "+reason)
	return 1, nil
}

func (l *deliveryLog) ExpireDeliveries(context.Context, time.Time) (int, error) {
	l.calls = append(l.calls, "expire")
	return 0, nil
}

func (l *deliveryLog) PurgeBefore(context.Context, time.Time) (int, error) {
	l.calls = append(l.calls, "purge")
	return 0, nil
}

func TestTheIdleCleanupEndsTheDeliveriesOnlyWhenNagareIsKnownToBeOff(t *testing.T) {
	reg := tenantregistry.New()
	tenant := applyRecord(reg, tenancy.KindSaaS, nagareWindows())
	unknown := tenancy.Tenant{ID: ids.NewV7(), Status: tenancy.StatusActive}
	cases := map[string]struct {
		tenant tenancy.Tenant
		now    time.Time
		want   []string
	}{
		"off":                    {tenant, turnedOff, []string{"end: " + domain.EndedByExtensionOff, "expire", "purge"}},
		"on again while it runs": {tenant, turnedBack, []string{"expire", "purge"}},
		"in doubt":               {unknown, turnedOff, []string{"expire", "purge"}},
	}
	for name, c := range cases {
		log := &deliveryLog{}
		loop, err := newIdleCleanupLoop(log, extensionSwitches{registry: reg, clock: clock.NewFake(c.now)}, Config{}, slog.New(slog.DiscardHandler))
		if err != nil {
			t.Fatal(err)
		}
		if err := loop.Run(tenancy.WithTenant(context.Background(), c.tenant)); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(log.calls, c.want) || loop.Interval != time.Hour {
			t.Errorf("%s: calls = %v every %v, want %v every hour", name, log.calls, loop.Interval, c.want)
		}
	}
}
