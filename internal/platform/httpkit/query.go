package httpkit

import (
	"net/url"
	"slices"
	"strings"
)

func CheckQueryValues(values url.Values) error {
	names := make([]string, 0, len(values))
	for name := range values {
		names = append(names, name)
	}
	slices.Sort(names)
	var problems FieldErrors
	for _, name := range names {
		if slices.ContainsFunc(values[name], isBlank) {
			problems.Add(name, "must not be empty when present")
		}
	}
	return problems.ToError()
}

func isBlank(value string) bool {
	return strings.TrimSpace(value) == ""
}
