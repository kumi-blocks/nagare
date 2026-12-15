package bootstrap

import (
	"fmt"
	"strings"
)

const (
	workerIngest      = "ingest"
	workerDispatch    = "dispatch"
	workerCleanup     = "cleanup"
	workerProvisioner = "provisioner"
)

// Workers says which loops the worker runs (NAGARE_WORKERS, ADR-0020).
type Workers struct {
	Ingest      bool
	Dispatch    bool
	Cleanup     bool
	Provisioner bool
}

func (w Workers) needsDatabase() bool {
	return w.Ingest || w.Dispatch || w.Cleanup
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
		case workerProvisioner:
			w.Provisioner = true
		default:
			return Workers{}, fmt.Errorf("invalid NAGARE_WORKERS value %q, expected a list of ingest, dispatch, cleanup and provisioner", value)
		}
	}
	if !w.Ingest && !w.Dispatch && !w.Cleanup && !w.Provisioner {
		return Workers{}, fmt.Errorf("NAGARE_WORKERS names no worker")
	}
	return w, nil
}
