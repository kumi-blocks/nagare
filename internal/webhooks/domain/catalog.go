package domain

import (
	_ "embed"
	"fmt"
	"slices"
	"strings"

	"go.yaml.in/yaml/v3"
)

//go:embed catalog.yaml
var catalogYAML []byte

const OriginNagare = "nagare"

type EventType struct {
	Type        string `yaml:"type"`
	Topic       string `yaml:"topic"`
	Origin      string `yaml:"origin"`
	Description string `yaml:"description"`
}

// IsValid says whether the entry names a type and either the topic Nagare consumes it from or that Nagare emits it.
func (t EventType) IsValid() bool {
	if !typePattern.MatchString(t.Type) {
		return false
	}
	if t.Origin == OriginNagare {
		return t.Topic == "" && strings.HasPrefix(t.Type, OriginNagare+".")
	}
	return t.Origin == "" && t.Topic != ""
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
		if !t.IsValid() {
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
		if t.Topic != "" {
			topics = append(topics, t.Topic)
		}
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
