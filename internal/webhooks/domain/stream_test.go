package domain

import (
	"slices"
	"testing"
)

func TestStreamBoundsFindTheEventsTheRetentionPurged(t *testing.T) {
	cases := map[string]struct {
		bounds   StreamBounds
		afterSeq int64
		lost     bool
	}{
		"next one retained":          {StreamBounds{OldestSeq: 11, LastSeq: 20}, 10, false},
		"inside the retention":       {StreamBounds{OldestSeq: 11, LastSeq: 20}, 15, false},
		"one purged":                 {StreamBounds{OldestSeq: 11, LastSeq: 20}, 9, true},
		"start of a fresh stream":    {StreamBounds{OldestSeq: 1, LastSeq: 3}, 0, false},
		"everything purged, read up": {StreamBounds{OldestSeq: 0, LastSeq: 20}, 20, false},
		"everything purged, behind":  {StreamBounds{OldestSeq: 0, LastSeq: 20}, 12, true},
		"no event ever":              {StreamBounds{}, 0, false},
	}
	for name, c := range cases {
		if got := c.bounds.HasLost(c.afterSeq); got != c.lost {
			t.Errorf("%s: lost = %v, want %v", name, got, c.lost)
		}
	}
}

func TestSplitForQueryKeepsTheSegmentBoundary(t *testing.T) {
	exact, prefixes := Filters{"kura.hold.*", "kura.transaction.created.v1", "nagare.*"}.SplitForQuery()
	if !slices.Equal(exact, []string{"kura.transaction.created.v1"}) || !slices.Equal(prefixes, []string{"kura.hold.", "nagare."}) {
		t.Fatalf("exact %v, prefixes %v", exact, prefixes)
	}
	exact, prefixes = Filters(nil).SplitForQuery()
	if exact == nil || prefixes == nil || len(exact)+len(prefixes) != 0 {
		t.Fatalf("no filter: exact %v, prefixes %v", exact, prefixes)
	}
}

func TestCatalogHasTheNagareTypesWithoutATopic(t *testing.T) {
	catalog, err := LoadCatalog()
	if err != nil {
		t.Fatal(err)
	}
	if !catalog.Contains(SubscriptionDisabledType) {
		t.Fatal("the catalog misses nagare.subscription.disabled.v1")
	}
	if want := []string{"kiroku.checkpoint.v1", "kiroku.entry.v1", "kura.hold.v1", "kura.transaction.v1", "mamori.decision.v1", "mamori.policy.v1", "mamori.review.v1"}; !slices.Equal(catalog.ListTopics(), want) {
		t.Fatalf("topics = %v, want %v", catalog.ListTopics(), want)
	}
	if err := catalog.CheckFilters(Filters{"nagare.*"}); err != nil {
		t.Fatal(err)
	}
	bad := []EventType{
		{Type: "nagare.subscription.disabled.v1", Origin: OriginNagare, Topic: "nagare.v1"},
		{Type: "kura.hold.created.v1", Origin: OriginNagare},
		{Type: "kura.hold.created.v1"},
	}
	for _, entry := range bad {
		if _, err := NewCatalog([]EventType{entry}); err == nil {
			t.Errorf("entry %+v accepted", entry)
		}
	}
}
