package domain

import (
	"errors"
	"slices"
	"strings"

	"github.com/kumi-blocks/libs/kumi-core/go/errs"
	"github.com/kumi-blocks/libs/kumi-core/go/ids"
)

// ErrTenantNotInRegistry is an event of a tenant the registry does not know yet; the consumer reads it again later.
var ErrTenantNotInRegistry = errors.New("webhooks: the tenant registry does not know the tenant yet")

// Contracts answers the modules a tenant has, the products it contracted and the extensions that come with them, from
// the tenant registry (ADR 08 section 8, ADR 25, ADR 41); it is false for a tenant the registry does not know.
type Contracts interface {
	ListModules(tenantID ids.UUID) ([]string, bool)
}

// ReadModule is the module of an event type, its first segment.
func ReadModule(eventType string) string {
	module, _, _ := strings.Cut(eventType, ".")
	return module
}

// IsContracted says whether a tenant with modules receives the type; the types of Nagare itself need no other module.
func IsContracted(eventType string, modules []string) bool {
	module := ReadModule(eventType)
	return module == OriginNagare || slices.Contains(modules, module)
}

// KeepContracted is the catalog of the types a tenant with modules can receive.
func (c Catalog) KeepContracted(modules []string) Catalog {
	kept := make([]EventType, 0, len(c.types))
	for _, t := range c.types {
		if IsContracted(t.Type, modules) {
			kept = append(kept, t)
		}
	}
	return Catalog{types: kept}
}

// CheckContractedFilters refuses a filter that matches no type of the catalog, and one that matches only types of
// modules the tenant did not contract.
func (c Catalog) CheckContractedFilters(filters Filters, modules []string) error {
	if err := c.CheckFilters(filters); err != nil {
		return err
	}
	contracted := c.KeepContracted(modules)
	for _, f := range filters {
		if !slices.ContainsFunc(contracted.types, func(t EventType) bool { return f.Match(t.Type) }) {
			return newModuleNotContracted(string(f))
		}
	}
	return nil
}

func newModuleNotContracted(filter string) error {
	return errs.Newf(errs.ModuleNotContracted, "event type filter %q matches only products the tenant did not contract", filter)
}
