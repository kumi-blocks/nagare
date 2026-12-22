//go:build integration

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"testing"

	"github.com/kumi-blocks/libs/kumi-tenancy/go/registry"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"
	"github.com/kumi-blocks/libs/kumi-testkit/go"
	"github.com/kumi-blocks/libs/kumi-testkit/go/kafkatest"
	"github.com/kumi-blocks/libs/kumi-testkit/go/pgtest"
	"github.com/kumi-blocks/libs/kumi-testkit/go/tenanttest"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/kumi-blocks/nagare/internal/platform/migrate"
	"github.com/kumi-blocks/nagare/migrations"
)

const (
	vaultImage      = "hashicorp/vault:1.21.4"
	vaultToken      = "nagare-test-root"
	transitKey      = "nagare-webhook-secrets"
	topicPartitions = 3
	baseSchema      = "nagare"
	jobsUser        = "nagare_jobs"
	jobsPassword    = "nagare_jobs"
)

var (
	postgresServer *pgtest.Server
	broker         *kafkatest.Broker
	vaultAddress   string
	appURL         string
	jobsURL        string
	adminURL       string
	tenants        *tenanttest.Fixture
	topics         = []string{"kura.transaction.v1", "kura.hold.v1", "kiroku.entry.v1", "kiroku.checkpoint.v1", "nagare.audit.v1"}
)

func TestMain(m *testing.M) {
	os.Exit(testkit.Run(m, setUp))
}

func setUp(ctx context.Context, teardown *testkit.Teardown) error {
	brokerStarted := make(chan error, 1)
	go func() {
		var err error
		broker, err = kafkatest.Start(ctx)
		if err == nil {
			err = broker.CreateTopics(ctx, topicPartitions, topics...)
		}
		brokerStarted <- err
	}()
	vaultStarted := make(chan error, 1)
	go func() {
		var err error
		vaultAddress, err = startVault(ctx, teardown)
		vaultStarted <- err
	}()
	var err error
	postgresServer, err = pgtest.Start(ctx)
	if postgresServer != nil {
		teardown.Add(postgresServer.Terminate)
	}
	brokerErr, vaultErr := <-brokerStarted, <-vaultStarted
	if broker != nil {
		teardown.Add(broker.Terminate)
	}
	if err = errors.Join(err, brokerErr, vaultErr); err != nil {
		return err
	}
	if err = postgresServer.Exec(ctx, "CREATE ROLE "+jobsUser+" LOGIN NOSUPERUSER NOBYPASSRLS PASSWORD '"+jobsPassword+"'"); err != nil {
		return err
	}
	tenants = tenanttest.NewExtensionFixture("nagare", 0)
	db, err := postgresServer.CreateDatabase(ctx, "nagare")
	if err != nil {
		return err
	}
	appURL, adminURL = db.AppURL, db.AdminURL
	if jobsURL, err = buildJobsURL(db.AppURL); err != nil {
		return err
	}
	return migrateBase(ctx, baseSchema)
}

// migrateBase migrates the product's schemas under base, once for every tenant, as migrate up does.
func migrateBase(ctx context.Context, base string) error {
	migrator, err := newMigrator(pgtest.AppRole, jobsUser, base)
	if err != nil {
		return err
	}
	return migrator.Up(ctx)
}

func newMigrator(appRole, jobsRole, base string) (*migrate.Migrator, error) {
	return migrate.New(slog.New(slog.DiscardHandler), migrate.Options{
		DatabaseURL: adminURL,
		AppRole:     appRole,
		JobsRole:    jobsRole,
		Source:      migrations.FS,
		BaseSchema:  base,
	})
}

func buildJobsURL(appURL string) (string, error) {
	parsed, err := url.Parse(appURL)
	if err != nil {
		return "", err
	}
	parsed.User = url.UserPassword(jobsUser, jobsPassword)
	return parsed.String(), nil
}

// newTenant registers a new active tenant with nagare on and the modules whose events it delivers: every tenant shares
// the product's schema.
func newTenant() tenancy.Tenant {
	return newTenantWith("kura")
}

// newTenantWith registers a tenant with products and both extensions on.
func newTenantWith(products ...string) tenancy.Tenant {
	tenant := tenants.AddTenantWith(tenanttest.NewTenant(), products...)
	changeTenant(tenant, func(rec *registry.Record) {
		rec.Extensions["kiroku"] = registry.Extension{AlwaysOn: true}
	})
	return tenant
}

// changeTenant publishes a new version of the tenant in the registry, as the Kanri does.
func changeTenant(tenant tenancy.Tenant, change func(*registry.Record)) {
	if err := tenants.ChangeRecord(tenant.ID, change); err != nil {
		panic(err)
	}
}

func startVault(ctx context.Context, teardown *testkit.Teardown) (string, error) {
	container, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        vaultImage,
			ExposedPorts: []string{"8200/tcp"},
			Env:          map[string]string{"VAULT_DEV_ROOT_TOKEN_ID": vaultToken, "SKIP_SETCAP": "true"},
			WaitingFor:   wait.ForHTTP("/v1/sys/health").WithPort("8200/tcp"),
		},
		Started: true,
	})
	if container != nil {
		teardown.Add(func() { _ = testcontainers.TerminateContainer(container) })
	}
	if err != nil {
		return "", fmt.Errorf("start vault: %w", err)
	}
	endpoint, err := container.PortEndpoint(ctx, "8200/tcp", "http")
	if err != nil {
		return "", err
	}
	if err = callVault(ctx, endpoint, "/v1/sys/mounts/transit", map[string]any{"type": "transit"}); err != nil {
		return "", err
	}
	return endpoint, callVault(ctx, endpoint, "/v1/transit/keys/"+transitKey, map[string]any{"derived": true})
}

func callVault(ctx context.Context, address, path string, body any) error {
	raw, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, address+path, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("X-Vault-Token", vaultToken)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	_ = resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("vault %s answered %d", path, resp.StatusCode)
	}
	return nil
}
