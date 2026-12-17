package tenants

import (
	"slices"
	"testing"

	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	tenantregistry "github.com/kumi-blocks/libs/kumi-tenancy/go/registry"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"
)

func TestContractsListTheProductsOfTheRegistryRecord(t *testing.T) {
	registry := tenantregistry.New()
	tenant := ids.NewV7()
	registry.Apply(tenantregistry.Record{TenantID: tenant, Version: 1, Status: tenancy.StatusSuspended,
		Products: map[string]tenancy.Entitlement{"nagare": {}, "kura": {}}})
	contracts := NewContracts(registry)
	if products, ok := contracts.ListProducts(tenant); !ok || !slices.Equal(products, []string{"kura", "nagare"}) {
		t.Fatalf("products = %v, %v", products, ok)
	}
	if _, ok := contracts.ListProducts(ids.NewV7()); ok {
		t.Fatal("an unknown tenant has no contract")
	}
}
