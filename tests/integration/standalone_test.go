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
	"github.com/kumi-blocks/libs/kumi-testkit/go/pgtest"
	"github.com/kumi-blocks/libs/kumi-testkit/go/tenanttest"

	"github.com/kumi-blocks/nagare/internal/platform/migrate"
	"github.com/kumi-blocks/nagare/internal/webhooks/adapters/keyport"
	"github.com/kumi-blocks/nagare/migrations"
)

func TestASingleTenantInstallDeliversWithoutHashiraOrVault(t *testing.T) {
	solo, err := tenanttest.NewSingle("tenant_solo")
	if err != nil {
		t.Fatal(err)
	}
	migrator, err := migrate.New(slog.New(slog.DiscardHandler), migrate.Options{
		DatabaseURL: adminURL,
		AppRole:     pgtest.AppRole,
		Source:      migrations.FS,
		BaseSchemas: solo.ListSchemas(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err = migrator.Up(context.Background()); err != nil {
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

	tenant := solo.FindTenant(t, "tenant_solo")
	n := startNagareWith(t, solo.Resolver, cipher)
	ep := newEndpoint(t)
	sub := n.subscribe(tenant, ep, "kura.transaction.*", "kura.hold.*")
	var ciphertext string
	queryAdmin(t, &ciphertext, "SELECT ciphertext FROM tenant_solo_nagare.subscription_secrets WHERE subscription_id = $1", sub.Subscription.Id.String())
	if !strings.HasPrefix(ciphertext, "kk1.local.") || strings.Contains(ciphertext, strings.TrimPrefix(sub.Secret, "whsec_")) {
		t.Fatalf("stored secret %q is not a local ciphertext", ciphertext)
	}

	n.startDispatch(tenant, ep)
	events := []kuraEvent{newTransactionEvent(), newTransactionEvent(), newHoldEvent("kura.hold.expired.v1", "expired")}
	publish(t, tenant, events...)
	waitForAccepted(t, ep, events, 20*time.Second)
	time.Sleep(500 * time.Millisecond)
	checkAcceptedOnce(t, ep, events)
	if bad := ep.listBadSigned(); len(bad) > 0 {
		t.Errorf("%d requests failed signature verification: %v", len(bad), bad)
	}
}
