//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/kumi-blocks/libs/kumi-events/go/auditfact"
	"github.com/kumi-blocks/libs/kumi-events/go/cloudevent"
	"github.com/kumi-blocks/libs/kumi-store/go/postgres"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"
	"github.com/kumi-blocks/libs/kumi-testkit/go/kafkatest"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/kumi-blocks/nagare/internal/platform/bootstrap"
)

const auditType = "nagare.audit.recorded.v1"

var auditTopic = auditfact.BuildTopic("nagare")

const testActorName = "Ana Souza"

type auditRow struct {
	eventType string
	topic     string
	headers   map[string]string
	payload   []byte
	fact      auditfact.Fact
}

// readAuditRows is the tenant's audit facts in its outbox, oldest first, read through the store on db's role.
func readAuditRows(t *testing.T, db *postgres.DB, tenant tenancy.Tenant) []auditRow {
	t.Helper()
	var rows []auditRow
	err := db.InTx(tenancy.WithTenant(context.Background(), tenant), func(ctx context.Context, tx pgx.Tx) error {
		found, err := tx.Query(ctx, "SELECT event_type, topic, headers, payload FROM outbox WHERE aggregate_type = 'audit' ORDER BY created_at, id")
		if err != nil {
			return err
		}
		rows, err = pgx.CollectRows(found, func(row pgx.CollectableRow) (auditRow, error) {
			var r auditRow
			if scanErr := row.Scan(&r.eventType, &r.topic, &r.headers, &r.payload); scanErr != nil {
				return r, scanErr
			}
			fact, parseErr := auditfact.ParseFact(r.payload)
			r.fact = fact
			return r, parseErr
		})
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return rows
}

func TestSubscriptionChangesGoToTheAuditTrailAndTheRelayPublishesThem(t *testing.T) {
	n := startNagare(t)
	tenant, intruder := newTenant(), newTenant()
	ep := newEndpoint(t)
	sub := n.subscribe(tenant, ep, "kura.transaction.*")
	rotated := n.call(tenant, http.MethodPost, "/nagare/v1/subscriptions/"+sub.Subscription.ID+"/secret/rotate", map[string]any{"overlap_seconds": 60})
	if rotated.status != http.StatusOK {
		t.Fatalf("rotate: %d %s", rotated.status, rotated.body)
	}

	rows := readAuditRows(t, n.db, tenant)
	if len(rows) != 2 {
		t.Fatalf("audit rows = %d, want the creation and the rotation", len(rows))
	}
	for i, action := range []string{"subscription.created", "subscription.secret_rotated"} {
		checkUserAuditRow(t, rows[i], action, sub.Subscription.ID)
	}
	host, err := url.Parse(ep.server.URL)
	if err != nil {
		t.Fatal(err)
	}
	if rows[0].fact.Details["url_host"] != host.Host || rows[1].fact.Details["overlap_seconds"] != float64(60) {
		t.Errorf("details = %v and %v", rows[0].fact.Details, rows[1].fact.Details)
	}
	for role, db := range map[string]*postgres.DB{"app": n.db, "jobs": n.jobs} {
		if seen := readAuditRows(t, db, intruder); len(seen) != 0 {
			t.Errorf("another tenant sees %d audit rows on the %s role", len(seen), role)
		}
	}

	producer, err := bootstrap.NewProducer(broker.Seeds)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(producer.Close)
	n.runLoop(tenant, bootstrap.NewRelayLoop(n.jobs, producer, slog.New(slog.DiscardHandler)))
	if published := readPublishedActions(t, tenant, 2); !slices.Equal(published, []string{"subscription.created", "subscription.secret_rotated"}) {
		t.Errorf("published = %v", published)
	}
	waitFor(t, "the outbox marked published", 10*time.Second, func() bool {
		var pending int
		queryAdmin(t, &pending, "SELECT count(*) FROM nagare_nagare.outbox WHERE tenant_id = $1 AND published_at IS NULL", tenant.ID)
		return pending == 0
	})
}

// checkUserAuditRow wants a successful fact on the subscription, by the user of the test token, without the secret
// nor the endpoint path.
func checkUserAuditRow(t *testing.T, row auditRow, action, subscriptionID string) {
	t.Helper()
	if row.eventType != auditType || row.topic != auditTopic || row.fact.Action != action || row.fact.Result != auditfact.ResultSuccess ||
		row.fact.TargetType != "subscription" || row.fact.TargetID != subscriptionID {
		t.Errorf("row = %s %s %+v, want %s", row.eventType, row.topic, row.fact, action)
	}
	if row.headers[cloudevent.HeaderActorID] != "authtest-user" || row.headers[cloudevent.HeaderActorType] != cloudevent.ActorUser {
		t.Errorf("%s actor headers = %v", action, row.headers)
	}
	if row.fact.ActorLabel != testActorName {
		t.Errorf("%s actor label = %q, want %q", action, row.fact.ActorLabel, testActorName)
	}
	if row.fact.ClientIP != requestIP {
		t.Errorf("%s address of the caller = %q, want %q", action, row.fact.ClientIP, requestIP)
	}
	if strings.Contains(string(row.payload), "whsec_") || strings.Contains(string(row.payload), "/hooks") {
		t.Errorf("%s payload leaks the secret or the endpoint path: %s", action, row.payload)
	}
}

// readPublishedActions reads the tenant's audit facts from Kafka and answers their actions, sorted.
func readPublishedActions(t *testing.T, tenant tenancy.Tenant, count int) []string {
	t.Helper()
	records := readTenantRecords(t, auditTopic, tenant, count)
	published := make([]string, 0, len(records))
	for _, record := range records {
		headers := kafkatest.ReadHeaders(record)
		if headers[cloudevent.HeaderType] != auditType || headers[cloudevent.HeaderSource] != "/nagare" || headers[cloudevent.HeaderActorType] != cloudevent.ActorUser {
			t.Errorf("record headers = %v", headers)
		}
		var fact auditfact.Fact
		if err := json.Unmarshal(record.Value, &fact); err != nil {
			t.Fatal(err)
		}
		published = append(published, fact.Action)
	}
	slices.Sort(published)
	return published
}

// readTenantRecords reads topic from the start until it has count records of the tenant.
func readTenantRecords(t *testing.T, topic string, tenant tenancy.Tenant, count int) []*kgo.Record {
	t.Helper()
	client, err := kgo.NewClient(kgo.SeedBrokers(broker.Seeds...), kgo.ConsumeTopics(topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	var records []*kgo.Record
	for len(records) < count {
		fetches := client.PollFetches(ctx)
		if ctx.Err() != nil {
			t.Fatalf("read %d of %d records of the tenant from %s", len(records), count, topic)
		}
		for _, record := range fetches.Records() {
			if kafkatest.ReadHeader(record, cloudevent.HeaderTenantID) == tenant.ID.String() {
				records = append(records, record)
			}
		}
	}
	return records
}

// checkSystemDisableAudited wants the disable in the tenant's audit trail with the dispatch job as actor.
func checkSystemDisableAudited(t *testing.T, n *nagare, tenant tenancy.Tenant, subscriptionID, reason string) {
	t.Helper()
	var disabled []auditRow
	for _, row := range readAuditRows(t, n.db, tenant) {
		if row.fact.Action == "subscription.disabled" {
			disabled = append(disabled, row)
		}
	}
	if len(disabled) != 1 {
		t.Fatalf("disable facts = %d, want one", len(disabled))
	}
	row := disabled[0]
	if row.headers[cloudevent.HeaderActorID] != "nagare" || row.headers[cloudevent.HeaderActorType] != cloudevent.ActorSystem {
		t.Errorf("disable actor headers = %v, want the system", row.headers)
	}
	if row.fact.TargetID != subscriptionID || row.fact.Reason != reason || row.fact.Details["status"] != "disabled" {
		t.Errorf("disable fact = %+v", row.fact)
	}
}
