package query

import (
	"context"
	"testing"
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/clock"
	"github.com/kumi-blocks/libs/kumi-core/go/errs"
	"github.com/kumi-blocks/libs/kumi-core/go/ids"

	"github.com/kumi-blocks/nagare/internal/webhooks/domain"
)

type fakeStream struct {
	events []domain.Event
	bounds domain.StreamBounds
	reads  int
	cutoff time.Time
}

func (f *fakeStream) ReadEventStream(_ context.Context, q domain.StreamQuery) (domain.StreamPage, error) {
	f.reads++
	f.cutoff = q.Cutoff
	var out []domain.Event
	for _, e := range f.events {
		if e.Seq > q.AfterSeq && (len(q.Types) == 0 || q.Types.Match(e.Type)) && len(out) < q.Limit {
			out = append(out, e)
		}
	}
	return domain.StreamPage{Events: out, Bounds: f.bounds}, nil
}

func (f *fakeStream) GetEvent(context.Context, ids.UUID, time.Time) (domain.Event, error) {
	return domain.Event{}, errs.New(errs.NotFound, "")
}

func newEvents(types ...string) []domain.Event {
	events := make([]domain.Event, len(types))
	for i, t := range types {
		events[i] = domain.Event{ID: ids.NewV7(), Seq: int64(i + 1), Type: t}
	}
	return events
}

func TestReadEventStreamPagesInSeqOrderAndPointsPastTheLastEvent(t *testing.T) {
	events := newEvents("kura.hold.created.v1", "kura.transaction.created.v1", "kura.hold.expired.v1")
	stream := &fakeStream{events: events, bounds: domain.StreamBounds{OldestSeq: 1, LastSeq: 3}}
	uc := NewReadEventStream(stream, clock.System(), 30*24*time.Hour, time.Millisecond)
	first, err := uc.Execute(context.Background(), ReadEventStreamInput{Limit: 2})
	if err != nil {
		t.Fatal(err)
	}
	if len(first.Events) != 2 || !first.HasMore || first.NextSeq != 2 {
		t.Fatalf("first page = %d events, has_more %v, next %d", len(first.Events), first.HasMore, first.NextSeq)
	}
	if age := time.Since(stream.cutoff); age < 30*24*time.Hour-time.Minute || age > 30*24*time.Hour+time.Minute {
		t.Fatalf("cutoff %v ago, want the retention", age)
	}
	second, err := uc.Execute(context.Background(), ReadEventStreamInput{AfterSeq: first.NextSeq, HasCursor: true, Limit: 2})
	if err != nil || len(second.Events) != 1 || second.HasMore || second.NextSeq != 3 {
		t.Fatalf("second page = %+v, %v", second, err)
	}
	empty, err := uc.Execute(context.Background(), ReadEventStreamInput{AfterSeq: 3, HasCursor: true, Limit: 2})
	if err != nil || len(empty.Events) != 0 || empty.NextSeq != 3 {
		t.Fatalf("empty page = %+v, %v", empty, err)
	}
}

func TestReadEventStreamSkipsWhatAFilteredReadAlreadyScanned(t *testing.T) {
	stream := &fakeStream{events: newEvents("kura.hold.created.v1", "kura.hold.expired.v1"), bounds: domain.StreamBounds{OldestSeq: 1, LastSeq: 2}}
	uc := NewReadEventStream(stream, clock.System(), time.Hour, time.Millisecond)
	out, err := uc.Execute(context.Background(), ReadEventStreamInput{Types: domain.Filters{"kura.transaction.*"}, Limit: 10})
	if err != nil || len(out.Events) != 0 || out.NextSeq != 2 {
		t.Fatalf("filtered read = %+v, %v", out, err)
	}
}

func TestReadEventStreamAnswersAnEmptyPageWhenTheWaitEnds(t *testing.T) {
	idle := &fakeStream{}
	started := time.Now()
	out, err := NewReadEventStream(idle, clock.System(), time.Hour, 5*time.Millisecond).Execute(context.Background(), ReadEventStreamInput{Limit: 10, Wait: 50 * time.Millisecond})
	if err != nil || len(out.Events) != 0 || time.Since(started) < 40*time.Millisecond || idle.reads < 2 {
		t.Fatalf("idle read = %+v after %v and %d reads, %v", out, time.Since(started), idle.reads, err)
	}
}
