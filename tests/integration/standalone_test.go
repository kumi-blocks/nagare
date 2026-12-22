//go:build integration

package integration

import (
	"bytes"
	"context"
	"encoding/base64"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/kumi-blocks/libs/kumi-keys/go/keys"
	keyslocal "github.com/kumi-blocks/libs/kumi-keys/go/keys/localkey"
	"github.com/kumi-blocks/libs/kumi-license/go/license"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/registry"
	"github.com/kumi-blocks/libs/kumi-testkit/go/kafkatest"
	"github.com/kumi-blocks/libs/kumi-testkit/go/tenanttest"

	"github.com/kumi-blocks/nagare/internal/platform/bootstrap"
	"github.com/kumi-blocks/nagare/internal/webhooks/adapters/keyport"
)

// TestABYOCInstallWithOneTenantFileDelivers is the single tenant install: the same code, with the tenant registry
// read from a tenants.json of one tenant (TENANCY_FEED=file), local keys instead of Vault and a schema of its own.
func TestABYOCInstallWithOneTenantFileDelivers(t *testing.T) {
	const base = "byoc"
	if err := migrateBase(context.Background(), base); err != nil {
		t.Fatal(err)
	}
	solo := tenanttest.NewExtensionFixture("nagare", 0)
	solo.AddTenantWith(tenanttest.NewTenant(), "kura")
	if err := solo.ChangeRecord(solo.Tenants[0].ID, func(rec *registry.Record) {
		rec.Extensions["nagare"] = registry.Extension{AlwaysOn: true}
	}); err != nil {
		t.Fatal(err)
	}
	tenantsFile := filepath.Join(t.TempDir(), "tenants.json")
	if err := solo.WriteFile(tenantsFile); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(tenantsFile)
	if err != nil {
		t.Fatal(err)
	}
	cfg := bootstrap.Config{Registry: registry.Config{Feed: registry.FeedFile, File: tenantsFile}}
	reg, _, err := bootstrap.BuildTenantRegistry(cfg, newLicenseFile(t, license.HashRegistry(raw)).checker, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	tenant := solo.Tenants[0]
	if listed := reg.ListTenants(); len(listed) != 1 || listed[0].ID != tenant.ID {
		t.Fatalf("registry = %+v, want the one tenant of the file", listed)
	}
	gate, err := bootstrap.NewTenantGate(reg)
	if err != nil {
		t.Fatal(err)
	}
	keyDir := t.TempDir()
	if err = os.MkdirAll(filepath.Join(keyDir, keyport.DefaultCipherKey), 0o700); err != nil {
		t.Fatal(err)
	}
	keyFile := filepath.Join(keyDir, keyport.DefaultCipherKey, "v1")
	if err = os.WriteFile(keyFile, []byte(base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{42}, 32))+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	port, err := keys.Open(context.Background(), keys.Config{
		Provider:  keyslocal.ProviderName,
		CipherKey: keyport.DefaultCipherKey,
		Local:     keys.LocalConfig{Dir: keyDir},
	}, keyslocal.Factory{})
	if err != nil {
		t.Fatal(err)
	}
	cipher := keyport.NewCipher(port.Cipher(), nil)

	kafka := startOwnBroker(t)
	n := startNagareWith(t, kafka, appURL, base, gate, reg, cipher)
	ep := newEndpoint(t)
	sub := n.subscribe(tenant, ep, "kura.transaction.*", "kura.hold.*")
	var ciphertext string
	queryAdmin(t, &ciphertext, "SELECT ciphertext FROM byoc_nagare.subscription_secrets WHERE subscription_id = $1", sub.Subscription.ID)
	if !strings.HasPrefix(ciphertext, "kk1.local.") || strings.Contains(ciphertext, strings.TrimPrefix(sub.Secret, "whsec_")) {
		t.Fatalf("stored secret %q is not a local ciphertext", ciphertext)
	}

	n.startDispatch(tenant, ep)
	events := []kuraEvent{newTransactionEvent(), newTransactionEvent(), newHoldEvent("kura.hold.expired.v1", "expired")}
	publishTo(t, kafka, tenant, events...)
	waitForAccepted(t, ep, events, 20*time.Second)
	time.Sleep(500 * time.Millisecond)
	checkAcceptedOnce(t, ep, events)
	if bad := ep.listBadSigned(); len(bad) > 0 {
		t.Errorf("%d requests failed signature verification: %v", len(bad), bad)
	}
}

// startOwnBroker gives the install its own Kafka, as a customer's is: on the shared one the ingest would first retry
// every event of the tenants of the other tests, which are not in its tenants.json.
func startOwnBroker(t *testing.T) *kafkatest.Broker {
	t.Helper()
	kafka, err := kafkatest.Start(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(kafka.Terminate)
	if err = kafka.CreateTopics(context.Background(), topicPartitions, topics...); err != nil {
		t.Fatal(err)
	}
	return kafka
}
