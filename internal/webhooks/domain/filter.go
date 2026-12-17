package domain

import (
	"regexp"
	"slices"
	"strings"
)

const (
	MaxFilters      = 50
	maxFilterLength = 200
	wildcardSuffix  = ".*"
)

var (
	typePattern   = regexp.MustCompile(`^[a-z][a-z0-9_]*(\.[a-z0-9_]+)+$`)
	filterPattern = regexp.MustCompile(`^[a-z][a-z0-9_]*(\.[a-z0-9_]+)*(\.\*)?$`)
)

// Filter is an event type (kura.transaction.created.v1) or a prefix ending in .* at a segment boundary.
type Filter string

type Filters []Filter

func ParseFilters(values []string) (Filters, error) {
	if len(values) == 0 || len(values) > MaxFilters {
		return nil, newInvalidFilters("must have between 1 and 50 event types")
	}
	filters := make(Filters, 0, len(values))
	for _, value := range values {
		if len(value) > maxFilterLength || !filterPattern.MatchString(value) {
			return nil, newInvalidFilters("must be event types or prefixes ending in .*")
		}
		if !strings.Contains(value, ".") {
			return nil, newInvalidFilters("a filter must name at least the source block, as in kura.*")
		}
		filters = append(filters, Filter(value))
	}
	slices.Sort(filters)
	return slices.Compact(filters), nil
}

func (f Filter) Match(eventType string) bool {
	if prefix, ok := strings.CutSuffix(string(f), wildcardSuffix); ok {
		return strings.HasPrefix(eventType, prefix+".")
	}
	return string(f) == eventType
}

func (fs Filters) Match(eventType string) bool {
	return slices.ContainsFunc(fs, func(f Filter) bool { return f.Match(eventType) })
}

func (fs Filters) ToStrings() []string {
	values := make([]string, len(fs))
	for i, f := range fs {
		values[i] = string(f)
	}
	return values
}

// SplitForQuery returns the exact types and the prefixes, with their trailing dot, a store matches the filters with.
func (fs Filters) SplitForQuery() (exact []string, prefixes []string) {
	exact, prefixes = []string{}, []string{}
	for _, f := range fs {
		if prefix, ok := strings.CutSuffix(string(f), wildcardSuffix); ok {
			prefixes = append(prefixes, prefix+".")
			continue
		}
		exact = append(exact, string(f))
	}
	return exact, prefixes
}
