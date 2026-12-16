//go:build integration

package integration

import (
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/kumi-labs/platform-nagare/internal/platform/bootstrap"
	"github.com/kumi-labs/platform-nagare/internal/webhooks/domain"
)

func TestARewrapMovesLegacyVaultSecretsToTheKeyPortAndDeliveriesStillSign(t *testing.T) {
	tenant := tenants.FindTenant(t, "tenant_f")
	n := startNagare(t)
	ep := newEndpoint(t)
	sub := n.subscribe(tenant, ep, "kura.transaction.*")
	secret, err := domain.ParseSecret(sub.Secret)
	if err != nil {
		t.Fatal(err)
	}
	legacy, err := newLegacyVault()
	if err != nil {
		t.Fatal(err)
	}
	old, err := legacy.Encrypt(context.Background(), tenant.ID, secret)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(old, "vault:v") {
		t.Fatalf("legacy ciphertext %q has no vault prefix", old)
	}
	execAdmin(t, "UPDATE tenant_f_nagare.subscription_secrets SET ciphertext = $1 WHERE subscription_id = $2", old, sub.Subscription.Id.String())

	n.cfg.RewrapInterval = 100 * time.Millisecond
	stop := n.runLoop(tenant, bootstrap.NewRewrapLoop(n.db, n.cipher, n.cfg, slog.New(slog.DiscardHandler)))
	var ciphertext string
	waitFor(t, "the rewrapped secret", 20*time.Second, func() bool {
		queryAdmin(t, &ciphertext, "SELECT ciphertext FROM tenant_f_nagare.subscription_secrets WHERE subscription_id = $1", sub.Subscription.Id.String())
		return strings.HasPrefix(ciphertext, "kk1.vault.")
	})
	stop()

	n.startDispatch(tenant, ep)
	events := []kuraEvent{newTransactionEvent(), newTransactionEvent()}
	publish(t, tenant, events...)
	waitForAccepted(t, ep, events, 20*time.Second)
	if bad := ep.listBadSigned(); len(bad) > 0 {
		t.Errorf("%d requests failed signature verification after the rewrap: %v", len(bad), bad)
	}
}
