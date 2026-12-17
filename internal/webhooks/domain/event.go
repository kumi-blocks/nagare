package domain

import (
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/ids"
)

// Event is a block event kept once per id, whatever the number of subscriptions it is delivered to.
type Event struct {
	ID          ids.UUID
	Seq         int64
	Type        string
	Source      string
	Subject     string
	Time        time.Time
	Data        []byte
	TraceParent string
	ReceivedAt  time.Time
}
