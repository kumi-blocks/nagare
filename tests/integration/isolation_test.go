//go:build integration

package integration

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/kumi-blocks/libs/kumi-store/go/postgres"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"
	"github.com/kumi-blocks/libs/kumi-testkit/go/pgtest"

	"github.com/kumi-blocks/nagare/internal/webhooks/httpapi"
)

const productSchema = baseSchema + "_nagare"

// seedTenant gives a new tenant a row in every table: a subscription with its secret, an event with its counter, and
// a delivery sent once.
func seedTenant(t *testing.T, n *nagare) (tenancy.Tenant, httpapi.SubscriptionWithSecret, kuraEvent) {
	t.Helper()
	tenant := newTenant()
	ep := newEndpoint(t)
	sub := n.subscribe(tenant, ep, "kura.transaction.*")
	stop := n.startDispatch(tenant, ep)
	event := newTransactionEvent()
	publish(t, tenant, event)
	// Stopping between the answer of the endpoint and the record of the attempt leaves the delivery to its lease.
	waitFor(t, "the delivery recorded", 20*time.Second, func() bool {
		return len(n.listDeliveries(tenant, sub.Subscription.ID, "delivered")) == 1
	})
	stop()
	return tenant, sub, event
}

func TestAnotherTenantSeesNoSubscriptionDeliveryOrEventThroughTheAPI(t *testing.T) {
	n := startNagare(t)
	owner, sub, event := seedTenant(t, n)
	intruder := newTenant()
	deliveries := n.listDeliveries(owner, sub.Subscription.ID, "")
	if len(deliveries) != 1 {
		t.Fatalf("owner deliveries = %+v, want one", deliveries)
	}
	subscriptionPath := "/nagare/v1/subscriptions/" + sub.Subscription.ID
	deliveryPath := subscriptionPath + "/deliveries/" + deliveries[0].ID

	var subscriptions httpapi.SubscriptionList
	n.callJSON(intruder, http.MethodGet, "/nagare/v1/subscriptions", nil, http.StatusOK, &subscriptions)
	if len(subscriptions.Data) != 0 {
		t.Errorf("the intruder lists %+v", subscriptions.Data)
	}
	if events, _ := n.readAll(intruder, nil); len(events) != 0 {
		t.Errorf("the intruder reads %+v on its stream", events)
	}
	intruderSub := n.subscribe(intruder, newEndpoint(t), "kura.transaction.*")
	eventPath := streamPath + "/" + event.id.String()
	checks := map[string]struct {
		method, path string
		body         any
	}{
		"get the subscription":     {http.MethodGet, subscriptionPath, nil},
		"update the subscription":  {http.MethodPatch, subscriptionPath, map[string]any{"description": "taken"}},
		"rotate the secret":        {http.MethodPost, subscriptionPath + "/secret/rotate", map[string]any{"overlap_seconds": 0}},
		"list the deliveries":      {http.MethodGet, subscriptionPath + "/deliveries", nil},
		"get the delivery":         {http.MethodGet, deliveryPath, nil},
		"retry the delivery":       {http.MethodPost, deliveryPath + "/retry", nil},
		"recover the subscription": {http.MethodPost, subscriptionPath + "/recover", map[string]any{"since": time.Now().Add(-time.Hour)}},
		"get the event":            {http.MethodGet, eventPath, nil},
		"redeliver to its own":     {http.MethodPost, eventPath + "/redeliver", map[string]any{"subscription_id": intruderSub.Subscription.ID}},
		"redeliver to the owner's": {http.MethodPost, eventPath + "/redeliver", map[string]any{"subscription_id": sub.Subscription.ID}},
		"delete the subscription":  {http.MethodDelete, subscriptionPath, nil},
	}
	for name, c := range checks {
		resp := n.call(intruder, c.method, c.path, c.body)
		if resp.status != http.StatusNotFound || !strings.Contains(string(resp.body), "KUMI-0005") {
			t.Errorf("%s: %d %s, want 404 KUMI-0005", name, resp.status, resp.body)
		}
	}
	if got := n.getSubscription(owner, sub.Subscription.ID); got.Description == "taken" || got.Status != "active" {
		t.Errorf("the owner's subscription changed: %+v", got)
	}
	var stolen int
	queryAdmin(t, &stolen, "SELECT count(*) FROM nagare_nagare.deliveries WHERE event_id = $1 AND tenant_id = $2", event.id, intruder.ID)
	if stolen != 0 {
		t.Errorf("the intruder has %d deliveries of the owner's event", stolen)
	}
}

// TestAQueryWithoutTenantFilterSeesOnlyItsTenant is the SaaS case: every tenant in the same tables, a query with no
// WHERE tenant_id, through the store every adapter uses, with the API's role and the jobs role.
func TestAQueryWithoutTenantFilterSeesOnlyItsTenant(t *testing.T) {
	n := startNagare(t)
	first, _, _ := seedTenant(t, n)
	second, _, _ := seedTenant(t, n)
	tables := listTenantTables(t)
	for role, db := range map[string]*postgres.DB{"app": n.db, "jobs": n.jobs} {
		for _, tenant := range []tenancy.Tenant{first, second} {
			err := db.InTx(tenancy.WithTenant(context.Background(), tenant), func(ctx context.Context, tx pgx.Tx) error {
				for _, table := range tables {
					seen, err := readTenantIDs(ctx, tx, table)
					if err != nil {
						return err
					}
					if !slices.Equal(seen, []string{tenant.ID.String()}) {
						t.Errorf("%s as %s on the %s role: tenants %v", table, tenant.ID, role, seen)
					}
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
		}
	}
}

func readTenantIDs(ctx context.Context, tx pgx.Tx, table string) ([]string, error) {
	rows, err := tx.Query(ctx, "SELECT DISTINCT tenant_id::text FROM "+table)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

func TestATransactionWithoutTenantSeesAndWritesNothing(t *testing.T) {
	n := startNagare(t)
	tenant, _, _ := seedTenant(t, n)
	tables := listTenantTables(t)
	for role, databaseURL := range map[string]string{"app": appURL, "jobs": jobsURL} {
		t.Run(role, func(t *testing.T) {
			ctx := context.Background()
			fresh := connect(t, databaseURL)
			checkClosedWithoutTenant(t, fresh, tables, tenant)

			reused := connect(t, databaseURL)
			scoped, err := reused.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = scoped.Exec(ctx, "SELECT set_config('kumi.tenant_id', $1, true)", tenant.ID.String()); err != nil {
				t.Fatal(err)
			}
			if err = scoped.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			checkClosedWithoutTenant(t, reused, tables, tenant)
		})
	}
}

func checkClosedWithoutTenant(t *testing.T, conn *pgx.Conn, tables []string, tenant tenancy.Tenant) {
	t.Helper()
	ctx := context.Background()
	for _, table := range tables {
		var count int
		if err := conn.QueryRow(ctx, "SELECT count(*) FROM "+table).Scan(&count); err != nil || count != 0 {
			t.Errorf("%s without tenant: %d rows, err %v", table, count, err)
		}
	}
	_, err := conn.Exec(ctx, "INSERT INTO event_counters (tenant_id, last_seq) VALUES ($1, 0) ON CONFLICT DO NOTHING", tenant.ID)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "42501" {
		t.Errorf("insert without tenant: %v, want a row level security violation", err)
	}
}

func TestEveryTenantTableForcesTheFailClosedPolicy(t *testing.T) {
	admin := connect(t, adminURL)
	tables := listTenantTables(t)
	if !slices.Contains(tables, "event_counters") || len(tables) < 6 {
		t.Fatalf("tenant tables = %v", tables)
	}
	for _, table := range tables {
		var enabled, forced bool
		err := admin.QueryRow(context.Background(), "SELECT relrowsecurity, relforcerowsecurity FROM pg_class WHERE oid = $1::regclass", productSchema+"."+table).
			Scan(&enabled, &forced)
		if err != nil || !enabled || !forced {
			t.Errorf("%s: row level security %v, forced %v, err %v", table, enabled, forced, err)
		}
		expressions := listPolicyExpressions(t, admin, table)
		if len(expressions) == 0 {
			t.Errorf("%s has no policy", table)
		}
		for _, expr := range expressions {
			if !strings.Contains(expr, "NULLIF(current_setting('kumi.tenant_id'::text, true), ''::text)") {
				t.Errorf("%s has policy expression %q, want the NULLIF form", table, expr)
			}
		}
	}
}

// listPolicyExpressions is the USING and the WITH CHECK of every policy on table.
func listPolicyExpressions(t *testing.T, admin *pgx.Conn, table string) []string {
	t.Helper()
	rows, err := admin.Query(context.Background(),
		"SELECT unnest(ARRAY[coalesce(qual, ''), coalesce(with_check, '')]) FROM pg_policies WHERE schemaname = $1 AND tablename = $2", productSchema, table)
	if err != nil {
		t.Fatal(err)
	}
	expressions, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}
	return expressions
}

func TestMigrateRefusesRolesThatRowLevelSecurityWouldNotHold(t *testing.T) {
	ctx := context.Background()
	admin := connect(t, adminURL)
	const bypass, heir = "nagare_bypass", "nagare_owner_heir"
	for _, statement := range []string{
		"CREATE ROLE " + bypass + " NOSUPERUSER BYPASSRLS",
		"CREATE ROLE " + heir + " NOSUPERUSER NOBYPASSRLS IN ROLE " + pgx.Identifier{admin.Config().User}.Sanitize(),
	} {
		if _, err := admin.Exec(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() { _, _ = admin.Exec(context.Background(), "DROP ROLE "+bypass+", "+heir) })
	cases := map[string]struct {
		appRole, jobsRole, want string
	}{
		"jobs role with BYPASSRLS":    {pgtest.AppRole, bypass, `jobs role "nagare_bypass" is a superuser or has BYPASSRLS`},
		"jobs role that is superuser": {pgtest.AppRole, admin.Config().User, "jobs role"},
		"app role with BYPASSRLS":     {bypass, jobsUser, `application role "nagare_bypass" is a superuser or has BYPASSRLS`},
		"jobs role heir of the owner": {pgtest.AppRole, heir, "owns the tables"},
		"app role heir of the owner":  {heir, jobsUser, "owns the tables"},
	}
	for name, c := range cases {
		migrator, err := newMigrator(c.appRole, c.jobsRole, baseSchema)
		if err != nil {
			t.Fatal(err)
		}
		if err := migrator.Up(ctx); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: err = %v, want %q", name, err, c.want)
		}
	}
}

// listTenantTables is every table of the product's schema with a tenant_id column.
func listTenantTables(t *testing.T) []string {
	t.Helper()
	rows, err := connect(t, adminURL).Query(context.Background(),
		"SELECT table_name::text FROM information_schema.columns WHERE table_schema = $1 AND column_name = 'tenant_id' ORDER BY 1", productSchema)
	if err != nil {
		t.Fatal(err)
	}
	tables, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}
	return tables
}

// connect opens a plain connection on the product's schema, outside the store: no tenant is set.
func connect(t *testing.T, databaseURL string) *pgx.Conn {
	t.Helper()
	config, err := pgx.ParseConfig(databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	config.RuntimeParams["search_path"] = productSchema
	conn, err := pgx.ConnectConfig(context.Background(), config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	return conn
}
