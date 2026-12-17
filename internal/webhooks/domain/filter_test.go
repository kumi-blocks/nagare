package domain

import (
	"slices"
	"testing"

	"github.com/kumi-blocks/libs/kumi-core/go/errs"
)

func TestParseFiltersSortsAndDropsRepeats(t *testing.T) {
	filters, err := ParseFilters([]string{"kura.transaction.created.v1", "kura.hold.*", "kura.hold.*"})
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"kura.hold.*", "kura.transaction.created.v1"}; !slices.Equal(filters.ToStrings(), want) {
		t.Fatalf("filters = %v, want %v", filters, want)
	}
}

func TestParseFiltersRefusesBadValues(t *testing.T) {
	cases := map[string][]string{
		"empty":            {},
		"no block":         {"*"},
		"bare block":       {"kura"},
		"upper case":       {"Kura.hold.*"},
		"wildcard inside":  {"kura.*.created.v1"},
		"partial wildcard": {"kura.hold*"},
	}
	for name, values := range cases {
		_, err := ParseFilters(values)
		if e, ok := errs.As(err); !ok || e.Code() != errs.ValidationFailed.Code {
			t.Errorf("%s: want a validation error, got %v", name, err)
		}
	}
}

func TestFilterMatchesAtSegmentBoundaries(t *testing.T) {
	cases := []struct {
		filter    Filter
		eventType string
		want      bool
	}{
		{"kura.hold.*", "kura.hold.expired.v1", true},
		{"kura.*", "kura.transaction.created.v1", true},
		{"kura.hold.*", "kura.holder.created.v1", false},
		{"kura.transaction.created.v1", "kura.transaction.created.v1", true},
		{"kura.transaction.created.v1", "kura.transaction.reversed.v1", false},
	}
	for _, c := range cases {
		if got := c.filter.Match(c.eventType); got != c.want {
			t.Errorf("%s.Match(%s) = %v, want %v", c.filter, c.eventType, got, c.want)
		}
	}
}

func TestCatalogRefusesFiltersThatMatchNothing(t *testing.T) {
	catalog, err := LoadCatalog()
	if err != nil {
		t.Fatal(err)
	}
	ok, _ := ParseFilters([]string{"kura.hold.*", "kura.transaction.created.v1"})
	if err := catalog.CheckFilters(ok); err != nil {
		t.Errorf("known filters: %v", err)
	}
	unknown, _ := ParseFilters([]string{"kura.balance.*"})
	if e, isErr := errs.As(catalog.CheckFilters(unknown)); !isErr || e.Code() != ErrUnknownEventType.Code {
		t.Errorf("unknown filter: want %s", ErrUnknownEventType.Code)
	}
	if want := []string{"kiroku.checkpoint.v1", "kiroku.entry.v1", "kura.hold.v1", "kura.transaction.v1"}; !slices.Equal(catalog.ListTopics(), want) {
		t.Errorf("topics = %v, want %v", catalog.ListTopics(), want)
	}
}
