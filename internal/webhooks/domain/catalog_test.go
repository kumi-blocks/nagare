package domain

import (
	"slices"
	"testing"
)

func TestCatalogDeliversKirokuEntriesAndCheckpoints(t *testing.T) {
	catalog, err := LoadCatalog()
	if err != nil {
		t.Fatal(err)
	}
	topics := map[string]string{}
	for _, entry := range catalog.ListTypes() {
		topics[entry.Type] = entry.Topic
	}
	want := map[string]string{"kiroku.entry.recorded.v1": "kiroku.entry.v1", "kiroku.checkpoint.signed.v1": "kiroku.checkpoint.v1"}
	for eventType, topic := range want {
		if got, ok := topics[eventType]; !ok || got != topic {
			t.Errorf("%s comes from %q, want %q", eventType, got, topic)
		}
		if !slices.Contains(catalog.ListTopics(), topic) {
			t.Errorf("the ingest does not consume %s", topic)
		}
	}
	filters, err := ParseFilters([]string{"kiroku.*"})
	if err != nil {
		t.Fatal(err)
	}
	if err = catalog.CheckFilters(filters); err != nil {
		t.Errorf("kiroku.*: %v", err)
	}
}
