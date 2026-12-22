package bootstrap

import (
	"github.com/kumi-blocks/libs/kumi-core/go/clock"
	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-events/go/cloudevent"
	tenantregistry "github.com/kumi-blocks/libs/kumi-tenancy/go/registry"
	"github.com/twmb/franz-go/pkg/kgo"
)

const auditExtension = "kiroku"

// extensionSwitches answers from the registry in memory which extensions a tenant has on now (ADR 41).
type extensionSwitches struct {
	registry *tenantregistry.Registry
	clock    clock.Clock
}

// isNagareOn follows the last known state even when the registry is stale: in doubt, the loops of every tenant would
// start.
func (s extensionSwitches) isNagareOn(tenantID ids.UUID) bool {
	rec, ok := s.registry.Lookup(tenantID)
	return ok && rec.IsExtensionOn(moduleName, s.clock.Now())
}

// isNagareKnownOff is false in doubt, for what cannot be undone.
func (s extensionSwitches) isNagareKnownOff(tenantID ids.UUID) bool {
	return !s.registry.Admits(tenantID, moduleName, s.clock.Now())
}

// recordsAccesses is true in doubt: an access that Kiroku drops costs less than a denial missing from the trail.
func (s extensionSwitches) recordsAccesses(tenantID ids.UUID) bool {
	return s.registry.Admits(tenantID, auditExtension, s.clock.Now())
}

// admitEvent wants Nagare on when the event happened, so a late consumer or a replay decides the same, and on now,
// because with the webhooks stopped the event would be stored for nothing (ADR 41 section 3).
func (s extensionSwitches) admitEvent(record *kgo.Record) bool {
	event := cloudevent.ReadEnvelope(record)
	return s.registry.Admits(event.TenantID, moduleName, event.Time) && s.registry.Admits(event.TenantID, moduleName, s.clock.Now())
}
