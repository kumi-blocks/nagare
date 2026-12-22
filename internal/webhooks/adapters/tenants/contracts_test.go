package tenants

import (
	"slices"
	"testing"

	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	tenantregistry "github.com/kumi-blocks/libs/kumi-tenancy/go/registry"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"
)

func TestContractsListTheProductsAndTheExtensionsOfTheRegistryRecord(t *testing.T) {
	kura := map[string]tenancy.Entitlement{"kura": {}}
	cases := map[string]struct {
		record tenantregistry.Record
		want   []string
	}{
		"products and extensions": {
			tenantregistry.Record{Products: kura, Extensions: map[string]tenantregistry.Extension{"nagare": {AlwaysOn: true}, "kiroku": {}}},
			[]string{"kiroku", "kura", "nagare"},
		},
		"the format before the extensions": {
			tenantregistry.Record{Products: map[string]tenancy.Entitlement{"nagare": {}, "kura": {}}},
			[]string{"kura", "nagare"},
		},
		"the same name in both": {
			tenantregistry.Record{Products: map[string]tenancy.Entitlement{"nagare": {}, "kura": {}}, Extensions: map[string]tenantregistry.Extension{"nagare": {}}},
			[]string{"kura", "nagare"},
		},
	}
	for name, c := range cases {
		registry := tenantregistry.New()
		c.record.TenantID, c.record.Version, c.record.Status = ids.NewV7(), 1, tenancy.StatusSuspended
		registry.Apply(c.record)
		if modules, ok := NewContracts(registry).ListModules(c.record.TenantID); !ok || !slices.Equal(modules, c.want) {
			t.Errorf("%s: modules = %v, %v", name, modules, ok)
		}
	}
	if _, ok := NewContracts(tenantregistry.New()).ListModules(ids.NewV7()); ok {
		t.Fatal("an unknown tenant has no contract")
	}
}
