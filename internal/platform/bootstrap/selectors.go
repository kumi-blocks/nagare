package bootstrap

import (
	"fmt"
	"strings"
)

const (
	workerIngest   = "ingest"
	workerDispatch = "dispatch"
	workerCleanup  = "cleanup"
)

// Workers says which loops the worker runs (NAGARE_WORKERS, ADR-0020).
type Workers struct {
	Ingest   bool
	Dispatch bool
	Cleanup  bool
}

// goesThroughTenants is true for the workers that run once per tenant on the jobs role (ADR 07, ADR 21).
func (w Workers) goesThroughTenants() bool {
	return w.Dispatch || w.Cleanup
}

func ParseWorkers(values []string) (Workers, error) {
	var w Workers
	for _, value := range values {
		switch strings.TrimSpace(value) {
		case workerIngest:
			w.Ingest = true
		case workerDispatch:
			w.Dispatch = true
		case workerCleanup:
			w.Cleanup = true
		default:
			return Workers{}, fmt.Errorf("invalid NAGARE_WORKERS value %q, expected a list of ingest, dispatch and cleanup", value)
		}
	}
	if !w.Ingest && !w.Dispatch && !w.Cleanup {
		return Workers{}, fmt.Errorf("NAGARE_WORKERS names no worker")
	}
	return w, nil
}
