package bootstrap

import (
	"context"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/kumi-blocks/libs/kumi-core/go/clock"
	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-events/go/consumer"
	tenantregistry "github.com/kumi-blocks/libs/kumi-tenancy/go/registry"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/kumi-blocks/nagare/internal/webhooks/domain"
	"github.com/kumi-blocks/nagare/internal/webhooks/eventsapi"
)

// transactionLog is the store of the ingest: it counts the transactions of each tenant and keeps the events inserted.
type transactionLog struct {
	domain.SubscriptionRepository
	domain.DeliveryRepository

	mu           sync.Mutex
	transactions map[ids.UUID]int
	events       []ids.UUID
	outage       error
}

func (l *transactionLog) RunInTx(ctx context.Context, fn func(ctx context.Context) error) error {
	tenant, err := tenancy.Require(ctx)
	if err != nil {
		return err
	}
	l.mu.Lock()
	l.transactions[tenant.ID]++
	outage := l.outage
	l.mu.Unlock()
	if outage != nil {
		return outage
	}
	return fn(ctx)
}

func (l *transactionLog) InsertEvent(_ context.Context, e domain.Event) (bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.events = append(l.events, e.ID)
	return true, nil
}

func (l *transactionLog) ListReceivers(context.Context, time.Time) ([]domain.Subscription, error) {
	return nil, nil
}

func (l *transactionLog) setOutage(err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.outage = err
}

func (l *transactionLog) countTransactions(tenantID ids.UUID) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.transactions[tenantID]
}

func (l *transactionLog) hasEvent(id ids.UUID) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Contains(l.events, id)
}

// ingestRun is the real ingest consumer on a broker in memory, over a tenant with Nagare on, off and on again, and a
// control tenant that always has it on. Every topic has one partition, so an event of the control tenant published last
// proves that the consumer went through the ones before it.
type ingestRun struct {
	t       *testing.T
	store   *transactionLog
	clock   *clock.Fake
	client  *kgo.Client
	tenant  tenancy.Tenant
	control tenancy.Tenant
}

func startIngest(t *testing.T, now time.Time, waitLoaded func(ctx context.Context) error) *ingestRun {
	t.Helper()
	catalog, err := domain.LoadCatalog()
	if err != nil {
		t.Fatal(err)
	}
	topics := append(catalog.ListTopics(), consumer.BuildRetryTopic(eventsapi.ConsumerName), consumer.BuildDeadLetterTopic(eventsapi.ConsumerName))
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, topics...))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cluster.Close)
	client, err := kgo.NewClient(kgo.SeedBrokers(cluster.ListenAddrs()...))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	reg := tenantregistry.New()
	run := &ingestRun{
		t: t, store: &transactionLog{transactions: map[ids.UUID]int{}}, clock: clock.NewFake(now), client: client,
		tenant:  applyRecord(reg, tenancy.KindSaaS, nagareWindows()),
		control: applyRecord(reg, tenancy.KindSaaS, map[string]tenantregistry.Extension{moduleName: {AlwaysOn: true}}),
	}
	ingest, err := newIngestConsumer(run.store, tenantSource{registry: reg, waitLoaded: waitLoaded}, run.clock,
		Config{KafkaBrokers: cluster.ListenAddrs(), DeliveryMaxAge: time.Hour}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- ingest.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("ingest consumer: %v", err)
		}
	})
	return run
}

func (r *ingestRun) publish(records ...*kgo.Record) {
	r.t.Helper()
	if err := r.client.ProduceSync(context.Background(), records...).FirstErr(); err != nil {
		r.t.Fatal(err)
	}
}

// passMarker publishes an event of the control tenant on topic and waits until it is stored.
func (r *ingestRun) passMarker(topic string) {
	r.t.Helper()
	marker, id := buildTransactionRecord(r.t, r.control.ID, r.clock.Now())
	marker.Topic = topic
	r.publish(marker)
	deadline := time.Now().Add(20 * time.Second)
	for !r.store.hasEvent(id) {
		if time.Now().After(deadline) {
			r.t.Fatalf("the consumer did not reach the end of %s", topic)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestTheEventsOfATenantWithNagareOffOpenNoTransaction(t *testing.T) {
	const topic = "kura.transaction.v1"
	retryTopic := consumer.BuildRetryTopic(eventsapi.ConsumerName)
	run := startIngest(t, turnedOff.Add(-time.Hour), nil)

	whileOn, whileOnID := buildTransactionRecord(t, run.tenant.ID, turnedOff.Add(-time.Hour))
	run.publish(whileOn)
	run.passMarker(topic)
	if got := run.store.countTransactions(run.tenant.ID); got != 1 || !run.store.hasEvent(whileOnID) {
		t.Fatalf("on: %d transactions, want the one of the event", got)
	}

	run.clock.Set(turnedOff.Add(time.Hour))
	for i := range 50 {
		during, _ := buildTransactionRecord(t, run.tenant.ID, turnedOff.Add(time.Duration(i)*time.Minute))
		run.publish(during)
	}
	delayed, _ := buildTransactionRecord(t, run.tenant.ID, turnedOff.Add(-time.Second))
	run.publish(delayed)
	run.passMarker(topic)
	if got := run.store.countTransactions(run.tenant.ID); got != 1 {
		t.Fatalf("off: %d transactions for 51 refused events, want 0", got-1)
	}

	run.clock.Set(turnedBack.Add(time.Hour))
	replayed, replayedID := buildTransactionRecord(t, run.tenant.ID, turnedOff.Add(time.Hour))
	replayedLate, replayedLateID := buildTransactionRecord(t, run.tenant.ID, turnedOff.Add(-time.Minute))
	replayed.Topic, replayedLate.Topic = retryTopic, retryTopic
	late, lateID := buildTransactionRecord(t, run.tenant.ID, turnedBack.Add(-time.Second))
	due, dueID := buildTransactionRecord(t, run.tenant.ID, turnedOff.Add(-time.Second))
	after, afterID := buildTransactionRecord(t, run.tenant.ID, turnedBack)
	run.publish(replayed, replayedLate, late, due, after)
	run.passMarker(topic)
	run.passMarker(retryTopic)
	for name, c := range map[string]struct {
		id   ids.UUID
		want bool
	}{
		"replay of the period off":     {replayedID, false},
		"replay from before it":        {replayedLateID, true},
		"late event of the period off": {lateID, false},
		"late event from before it":    {dueID, true},
		"event from after it is on":    {afterID, true},
	} {
		if got := run.store.hasEvent(c.id); got != c.want {
			t.Errorf("on again, %s: stored = %v", name, got)
		}
	}
	if got := run.store.countTransactions(run.tenant.ID); got != 4 {
		t.Errorf("on again: %d transactions, want 4, one per event stored", got)
	}
}

func TestTheIngestReadsNothingBeforeTheRegistryIsLoaded(t *testing.T) {
	loaded := make(chan struct{})
	run := startIngest(t, turnedOff.Add(time.Hour), func(ctx context.Context) error {
		select {
		case <-loaded:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	during, _ := buildTransactionRecord(t, run.tenant.ID, turnedOff.Add(time.Minute))
	first, firstID := buildTransactionRecord(t, run.control.ID, turnedOff)
	run.publish(during, first)
	time.Sleep(300 * time.Millisecond)
	if run.store.hasEvent(firstID) {
		t.Fatal("the consumer read an event before the registry was loaded")
	}
	close(loaded)
	run.passMarker("kura.transaction.v1")
	if !run.store.hasEvent(firstID) || run.store.countTransactions(run.tenant.ID) != 0 {
		t.Errorf("after the load: control stored = %v, %d transactions of the tenant that is off",
			run.store.hasEvent(firstID), run.store.countTransactions(run.tenant.ID))
	}
}

func TestAnEventWaitsForTheDatabaseInsteadOfBecomingADeadLetter(t *testing.T) {
	const topic = "kura.transaction.v1"
	run := startIngest(t, turnedOff.Add(-time.Hour), nil)
	run.passMarker(topic)
	run.store.setOutage(&pgconn.PgError{Code: "57P03", Message: "the database system is starting up"})
	event, eventID := buildTransactionRecord(t, run.tenant.ID, turnedOff.Add(-time.Hour))
	run.publish(event)
	deadline := time.Now().Add(30 * time.Second)
	for run.store.countTransactions(run.tenant.ID) <= consumer.DefaultMaxAttempts {
		if time.Now().After(deadline) {
			t.Fatalf("the consumer gave up after %d tries", run.store.countTransactions(run.tenant.ID))
		}
		time.Sleep(5 * time.Millisecond)
	}

	run.store.setOutage(nil)
	run.passMarker(topic)
	if !run.store.hasEvent(eventID) {
		t.Fatal("the event was lost with the outage")
	}
}
