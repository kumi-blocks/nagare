package domain

import (
	"slices"
	"testing"

	"github.com/kumi-blocks/libs/kumi-core/go/errs"
)

func TestOnlyContractedProductsAndNagareItselfAreReceived(t *testing.T) {
	products := []string{"nagare", "kiroku"}
	for eventType, want := range map[string]bool{
		"kiroku.entry.recorded.v1":        true,
		"nagare.subscription.disabled.v1": true,
		"kura.transaction.created.v1":     false,
	} {
		if got := IsContracted(eventType, products); got != want {
			t.Errorf("%s = %v", eventType, got)
		}
	}
	if !IsContracted("nagare.subscription.disabled.v1", nil) {
		t.Error("the types of Nagare need no other product")
	}
}

func TestKeepContractedListsOnlyTheTypesOfTheContract(t *testing.T) {
	catalog, err := LoadCatalog()
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range catalog.KeepContracted([]string{"nagare", "kiroku"}).ListTypes() {
		if product := ReadProduct(entry.Type); product != "kiroku" && product != OriginNagare {
			t.Errorf("%s listed without its product", entry.Type)
		}
	}
	if !slices.ContainsFunc(catalog.KeepContracted([]string{"kura"}).ListTypes(), func(e EventType) bool { return e.Type == "kura.transaction.created.v1" }) {
		t.Error("kura types missing for a tenant with kura")
	}
}

func TestCheckContractedFiltersTellsAnUnknownTypeFromAProductOutOfContract(t *testing.T) {
	catalog, err := LoadCatalog()
	if err != nil {
		t.Fatal(err)
	}
	parse := func(values ...string) Filters {
		filters, parseErr := ParseFilters(values)
		if parseErr != nil {
			t.Fatal(parseErr)
		}
		return filters
	}
	products := []string{"nagare", "kiroku"}
	if err = catalog.CheckContractedFilters(parse("kiroku.*", "nagare.*"), products); err != nil {
		t.Fatalf("contracted filters: %v", err)
	}
	if err = catalog.CheckContractedFilters(parse("kiroku.*", "kura.transaction.*"), products); !errs.HasCode(err, errs.ModuleNotContracted) {
		t.Fatalf("kura without the contract: %v", err)
	}
	if err = catalog.CheckContractedFilters(parse("kura.balance.*"), products); !errs.HasCode(err, ErrUnknownEventType) {
		t.Fatalf("an unknown type stays unknown: %v", err)
	}
	if err = catalog.CheckContractedFilters(parse("kura.*"), []string{"nagare", "kura"}); err != nil {
		t.Fatalf("kura with the contract: %v", err)
	}
}
