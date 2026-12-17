package tenants

import (
	"maps"
	"slices"

	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	tenantregistry "github.com/kumi-blocks/libs/kumi-tenancy/go/registry"

	"github.com/kumi-blocks/nagare/internal/webhooks/domain"
)

// Contracts reads the products of a tenant from the tenant registry in memory: no call to the control plane.
type Contracts struct {
	registry *tenantregistry.Registry
}

var _ domain.Contracts = Contracts{}

func NewContracts(registry *tenantregistry.Registry) Contracts {
	return Contracts{registry: registry}
}

func (c Contracts) ListProducts(tenantID ids.UUID) ([]string, bool) {
	rec, ok := c.registry.Lookup(tenantID)
	if !ok {
		return nil, false
	}
	return slices.Sorted(maps.Keys(rec.Products)), true
}
