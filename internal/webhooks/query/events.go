package query

import (
	"context"
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/clock"
	"github.com/kumi-blocks/libs/kumi-core/go/errs"
	"github.com/kumi-blocks/libs/kumi-core/go/ids"

	"github.com/kumi-blocks/nagare/internal/webhooks/domain"
)

const DefaultStreamPollInterval = 500 * time.Millisecond

type ReadEventStreamInput struct {
	// AfterSeq is 0 without a cursor: the read starts at the oldest retained event.
	AfterSeq  int64
	HasCursor bool
	Types     domain.Filters
	Limit     int
	Wait      time.Duration
}

type ReadEventStreamOutput struct {
	Events  []domain.Event
	HasMore bool
	// NextSeq is where the next read starts: the last event returned or, when none matched, the last seq given to
	// the tenant, so a filtered read does not scan the same events again.
	NextSeq int64
}

// ReadEventStream reads the tenant's events in seq order after a cursor (ADR 18). A cursor that points before
// events the retention already purged is NAGARE-0005: the gap is explicit, never skipped in silence.
type ReadEventStream struct {
	events       domain.EventReader
	clock        clock.Clock
	retention    time.Duration
	pollInterval time.Duration
}

func NewReadEventStream(events domain.EventReader, c clock.Clock, retention, pollInterval time.Duration) *ReadEventStream {
	if pollInterval <= 0 {
		pollInterval = DefaultStreamPollInterval
	}
	return &ReadEventStream{events: events, clock: c, retention: retention, pollInterval: pollInterval}
}

func (uc *ReadEventStream) Execute(ctx context.Context, in ReadEventStreamInput) (out ReadEventStreamOutput, err error) {
	ctx, span := startWebhooksSpan(ctx, "read_event_stream")
	defer func() { endWebhooksSpan(span, err) }()
	deadline := uc.clock.Now().Add(min(in.Wait, domain.MaxStreamWait))
	for {
		out, err = uc.readOnce(ctx, in)
		if err != nil || len(out.Events) > 0 || !uc.clock.Now().Add(uc.pollInterval).Before(deadline) {
			return out, err
		}
		select {
		case <-ctx.Done():
			return out, nil
		case <-time.After(uc.pollInterval):
		}
	}
}

func (uc *ReadEventStream) readOnce(ctx context.Context, in ReadEventStreamInput) (ReadEventStreamOutput, error) {
	page, err := uc.events.ReadEventStream(ctx, domain.StreamQuery{
		AfterSeq: in.AfterSeq,
		Types:    in.Types,
		Limit:    in.Limit + 1,
		Cutoff:   uc.clock.Now().Add(-uc.retention),
	})
	if err != nil {
		return ReadEventStreamOutput{}, err
	}
	if in.HasCursor && page.Bounds.HasLost(in.AfterSeq) {
		return ReadEventStreamOutput{}, errs.New(domain.ErrCursorExpired,
			"events after this cursor were purged by the 30-day retention; read again without a cursor to start at the oldest retained event")
	}
	out := ReadEventStreamOutput{Events: page.Events, NextSeq: max(in.AfterSeq, page.Bounds.LastSeq)}
	if len(out.Events) > in.Limit {
		out.Events, out.HasMore = out.Events[:in.Limit], true
	}
	if n := len(out.Events); n > 0 {
		out.NextSeq = out.Events[n-1].Seq
	}
	return out, nil
}

type GetEvent struct {
	events    domain.EventReader
	clock     clock.Clock
	retention time.Duration
}

func NewGetEvent(events domain.EventReader, c clock.Clock, retention time.Duration) *GetEvent {
	return &GetEvent{events: events, clock: c, retention: retention}
}

func (uc *GetEvent) Execute(ctx context.Context, id ids.UUID) (out domain.Event, err error) {
	ctx, span := startWebhooksSpan(ctx, "get_event")
	defer func() { endWebhooksSpan(span, err) }()
	return uc.events.GetEvent(ctx, id, uc.clock.Now().Add(-uc.retention))
}
