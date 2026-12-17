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

// Contracts answers the products a tenant contracted, from the tenant registry (ADR 08 section 8, ADR 25); it is
// false for a tenant the registry does not know.
type Contracts interface {
	ListProducts(tenantID ids.UUID) ([]string, bool)
}

// ReadProduct is the product of an event type, its first segment.
func ReadProduct(eventType string) string {
	product, _, _ := strings.Cut(eventType, ".")
	return product
}

// IsContracted says whether a tenant with products receives the type; the types of Nagare itself need no other product.
func IsContracted(eventType string, products []string) bool {
	product := ReadProduct(eventType)
	return product == OriginNagare || slices.Contains(products, product)
}

// KeepContracted is the catalog of the types a tenant with products can receive.
func (c Catalog) KeepContracted(products []string) Catalog {
	kept := make([]EventType, 0, len(c.types))
	for _, t := range c.types {
		if IsContracted(t.Type, products) {
			kept = append(kept, t)
		}
	}
	return Catalog{types: kept}
}

// CheckContractedFilters refuses a filter that matches no type of the catalog, and one that matches only types of
// products the tenant did not contract.
func (c Catalog) CheckContractedFilters(filters Filters, products []string) error {
	if err := c.CheckFilters(filters); err != nil {
		return err
	}
	contracted := c.KeepContracted(products)
	for _, f := range filters {
		if !slices.ContainsFunc(contracted.types, func(t EventType) bool { return f.Match(t.Type) }) {
			return newProductNotContracted(string(f))
		}
	}
	return nil
}

func newProductNotContracted(filter string) error {
	return errs.Newf(errs.ModuleNotContracted, "event type filter %q matches only products the tenant did not contract", filter)
}
