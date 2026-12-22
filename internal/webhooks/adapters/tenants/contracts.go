package tenants

import (
	"maps"
	"slices"

	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	tenantregistry "github.com/kumi-blocks/libs/kumi-tenancy/go/registry"

	"github.com/kumi-blocks/nagare/internal/webhooks/domain"
)

// Contracts reads the modules of a tenant from the tenant registry in memory: no call to the control plane.
type Contracts struct {
	registry *tenantregistry.Registry
}

var _ domain.Contracts = Contracts{}

func NewContracts(registry *tenantregistry.Registry) Contracts {
	return Contracts{registry: registry}
}

// ListModules counts an extension the tenant turned off: Kiroku off still records what an operator of Kumi does (ADR 41
// section 6), and those entries are events of the tenant.
func (c Contracts) ListModules(tenantID ids.UUID) ([]string, bool) {
	rec, ok := c.registry.Lookup(tenantID)
	if !ok {
		return nil, false
	}
	modules := slices.AppendSeq(slices.Collect(maps.Keys(rec.Products)), maps.Keys(rec.Extensions))
	slices.Sort(modules)
	return slices.Compact(modules), true
}
