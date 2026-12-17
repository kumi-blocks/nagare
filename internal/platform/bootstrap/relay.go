package bootstrap

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-events/go/cloudevent"
	"github.com/kumi-blocks/libs/kumi-events/go/relay"
	pgstore "github.com/kumi-blocks/libs/kumi-store/go/postgres"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	relayLoopName = "outbox-relay"
	relayInterval = time.Second
)

// NewProducer is the idempotent producer of the relay, which waits for every in-sync replica.
func NewProducer(brokers []string) (*kgo.Client, error) {
	if len(brokers) == 0 {
		return nil, errors.New("KAFKA_BROKERS is required to run the relay worker")
	}
	producer, err := relay.NewProducer(brokers)
	if err != nil {
		return nil, fmt.Errorf("create kafka producer: %w", err)
	}
	return producer, nil
}

// NewRelayLoop publishes the outbox of each tenant, on the jobs role, as the tenant supervisor runs it once per
// tenant: Nagare's own facts, such as nagare.audit.recorded.v1 (ADR 23).
func NewRelayLoop(db *pgstore.DB, producer relay.Producer, logger *slog.Logger) TenantLoop {
	relays := &tenantRelays{db: db, producer: producer, logger: logger, byTenant: map[ids.UUID]*relay.Relay{}}
	return TenantLoop{Name: relayLoopName, Interval: relayInterval, Run: relays.relayPending}
}

// tenantRelays keeps one relay per tenant, so each keeps its own cleanup schedule across ticks.
type tenantRelays struct {
	db       *pgstore.DB
	producer relay.Producer
	logger   *slog.Logger

	mu       sync.Mutex
	byTenant map[ids.UUID]*relay.Relay
}

func (r *tenantRelays) relayPending(ctx context.Context) error {
	tenant, err := tenancy.Require(ctx)
	if err != nil {
		return err
	}
	tenantRelay, err := r.loadRelay(tenant)
	if err != nil {
		return err
	}
	return tenantRelay.RelayPending(ctx)
}

func (r *tenantRelays) loadRelay(tenant tenancy.Tenant) (*relay.Relay, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if existing, ok := r.byTenant[tenant.ID]; ok {
		return existing, nil
	}
	created, err := relay.New(relay.NewPostgresSource(r.db, tenant), r.producer, relay.Config{Source: cloudevent.BuildSource(productName), Logger: r.logger})
	if err != nil {
		return nil, err
	}
	r.byTenant[tenant.ID] = created
	return created, nil
}
