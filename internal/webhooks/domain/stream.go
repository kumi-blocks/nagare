package domain

import "time"

const (
	DefaultStreamLimit = 100
	MaxStreamLimit     = 500
	MaxStreamWait      = 20 * time.Second
	MaxRecoverBatch    = 10_000
)

// StreamQuery reads the events of the tenant after AfterSeq, in seq order, from the oldest one still retained.
type StreamQuery struct {
	AfterSeq int64
	Types    Filters
	Limit    int
	Cutoff   time.Time
}

// StreamBounds are the oldest seq still retained (0 when none is) and the last seq ever given to the tenant.
type StreamBounds struct {
	OldestSeq int64
	LastSeq   int64
}

// HasLost says whether events after afterSeq were purged by the retention. seq has no gaps, so anything between
// afterSeq and the oldest retained seq is gone.
func (b StreamBounds) HasLost(afterSeq int64) bool {
	if b.OldestSeq == 0 {
		return afterSeq < b.LastSeq
	}
	return afterSeq+1 < b.OldestSeq
}

type StreamPage struct {
	Events []Event
	Bounds StreamBounds
}

// RecoverQuery selects the retained events a subscription receives whose time is in [Since, Until).
type RecoverQuery struct {
	Subscription Subscription
	Since        time.Time
	Until        time.Time
	Cutoff       time.Time
	Limit        int
}

type RecoverResult struct {
	Recovered int
	HasMore   bool
	NextSince *time.Time
}
