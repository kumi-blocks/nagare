package domain

import (
	_ "embed"
	"fmt"
	"slices"

	"go.yaml.in/yaml/v3"
)

//go:embed catalog.yaml
var catalogYAML []byte

type EventType struct {
	Type        string `yaml:"type"`
	Topic       string `yaml:"topic"`
	Description string `yaml:"description"`
}

// Catalog is the list of event types a subscription can receive; only these are consumed and delivered.
type Catalog struct {
	types []EventType
}

func LoadCatalog() (Catalog, error) {
	var file struct {
		Types []EventType `yaml:"types"`
	}
	if err := yaml.Unmarshal(catalogYAML, &file); err != nil {
		return Catalog{}, fmt.Errorf("webhooks: read event catalog: %w", err)
	}
	return NewCatalog(file.Types)
}

func NewCatalog(types []EventType) (Catalog, error) {
	seen := map[string]bool{}
	for _, t := range types {
		if !typePattern.MatchString(t.Type) || t.Topic == "" {
			return Catalog{}, fmt.Errorf("webhooks: invalid catalog entry %q", t.Type)
		}
		if seen[t.Type] {
			return Catalog{}, fmt.Errorf("webhooks: event type %q listed twice", t.Type)
		}
		seen[t.Type] = true
	}
	return Catalog{types: slices.Clone(types)}, nil
}

func (c Catalog) ListTypes() []EventType {
	return slices.Clone(c.types)
}

func (c Catalog) ListTopics() []string {
	topics := make([]string, 0, len(c.types))
	for _, t := range c.types {
		topics = append(topics, t.Topic)
	}
	slices.Sort(topics)
	return slices.Compact(topics)
}

func (c Catalog) Contains(eventType string) bool {
	return slices.ContainsFunc(c.types, func(t EventType) bool { return t.Type == eventType })
}

// CheckFilters refuses a filter that matches no type of the catalog.
func (c Catalog) CheckFilters(filters Filters) error {
	for _, f := range filters {
		if !slices.ContainsFunc(c.types, func(t EventType) bool { return f.Match(t.Type) }) {
			return newUnknownEventType(string(f))
		}
	}
	return nil
}
