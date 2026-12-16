package command

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/kumi-labs/kumi-core/go/ids"
	"github.com/kumi-labs/kumi-keys/go/keys/keystest"
	"github.com/kumi-labs/kumi-tenancy/go/tenancy"

	"github.com/kumi-labs/platform-nagare/internal/webhooks/adapters/keyport"
	"github.com/kumi-labs/platform-nagare/internal/webhooks/adapters/localkey"
	"github.com/kumi-labs/platform-nagare/internal/webhooks/domain"
)

type memorySecrets struct {
	rows     []domain.StoredSecret
	stale    bool
	listFail error
}

func (m *memorySecrets) ListStoredSecrets(context.Context) ([]domain.StoredSecret, error) {
	return append([]domain.StoredSecret(nil), m.rows...), m.listFail
}

func (m *memorySecrets) ReplaceCiphertext(_ context.Context, secret domain.StoredSecret, ciphertext string) (bool, error) {
	if m.stale {
		return false, nil
	}
	for i, row := range m.rows {
		if row.SubscriptionID == secret.SubscriptionID && row.Version == secret.Version && row.Ciphertext == secret.Ciphertext {
			m.rows[i].Ciphertext = ciphertext
			return true, nil
		}
	}
	return false, nil
}

type rewrapFixture struct {
	ctx    context.Context
	tenant ids.UUID
	legacy *localkey.Cipher
	cipher *keyport.Cipher
	fake   *keystest.Fake
}

func newRewrapFixture(t *testing.T) rewrapFixture {
	t.Helper()
	legacy, err := localkey.NewCipher(bytes.Repeat([]byte{9}, 32), 1)
	if err != nil {
		t.Fatal(err)
	}
	port, fake := keystest.NewKeys(t, keyport.DefaultCipherKey)
	tenant := ids.NewV7()
	return rewrapFixture{
		ctx:    tenancy.WithTenant(context.Background(), tenancy.Tenant{ID: tenant}),
		tenant: tenant,
		legacy: legacy,
		cipher: keyport.NewCipher(port.Cipher(), map[string]keyport.LegacyReader{"local:": legacy}),
		fake:   fake,
	}
}

func (f rewrapFixture) sealLegacy(t *testing.T, plaintext string) string {
	t.Helper()
	sealed, err := f.legacy.Encrypt(context.Background(), f.tenant, []byte(plaintext))
	if err != nil {
		t.Fatal(err)
	}
	return sealed
}

func discardLogger() *slog.Logger {
	return slog.New(slog.DiscardHandler)
}

func TestRewrapMovesLegacyAndRotatedSecretsToTheCurrentKey(t *testing.T) {
	f := newRewrapFixture(t)
	current, err := f.cipher.Encrypt(f.ctx, f.tenant, []byte("whsec_current"))
	if err != nil {
		t.Fatal(err)
	}
	f.fake.RotateDataKey(keyport.DefaultCipherKey)
	rotated, err := f.cipher.Encrypt(f.ctx, f.tenant, []byte("whsec_rotated"))
	if err != nil {
		t.Fatal(err)
	}
	store := &memorySecrets{rows: []domain.StoredSecret{
		{SubscriptionID: ids.NewV7(), Version: 1, Ciphertext: f.sealLegacy(t, "whsec_legacy")},
		{SubscriptionID: ids.NewV7(), Version: 2, Ciphertext: current},
		{SubscriptionID: ids.NewV7(), Version: 1, Ciphertext: rotated},
	}}
	if err = NewRewrapSecrets(store, f.cipher, discardLogger()).Execute(f.ctx); err != nil {
		t.Fatal(err)
	}
	want := []string{"whsec_legacy", "whsec_current", "whsec_rotated"}
	for i, row := range store.rows {
		if f.cipher.NeedsRewrap(row.Ciphertext) {
			t.Errorf("row %d still asks for a rewrap: %q", i, row.Ciphertext)
		}
		plain, decryptErr := f.cipher.Decrypt(f.ctx, f.tenant, row.Ciphertext)
		if decryptErr != nil || string(plain) != want[i] {
			t.Errorf("row %d opens to %q, %v", i, plain, decryptErr)
		}
	}
	if store.rows[2].Ciphertext != rotated {
		t.Error("a secret already under the current key was rewritten")
	}
}

func TestRewrapKeepsGoingAndReportsTheSecretsItCouldNotMove(t *testing.T) {
	f := newRewrapFixture(t)
	broken := "local:v1:broken"
	store := &memorySecrets{rows: []domain.StoredSecret{
		{SubscriptionID: ids.NewV7(), Version: 1, Ciphertext: broken},
		{SubscriptionID: ids.NewV7(), Version: 1, Ciphertext: f.sealLegacy(t, "whsec_ok")},
	}}
	err := NewRewrapSecrets(store, f.cipher, discardLogger()).Execute(f.ctx)
	if err == nil || !strings.Contains(err.Error(), "1 secrets") {
		t.Fatalf("Execute = %v, want one failure", err)
	}
	if store.rows[0].Ciphertext != broken {
		t.Error("the broken secret was overwritten")
	}
	if f.cipher.NeedsRewrap(store.rows[1].Ciphertext) {
		t.Error("the good secret was not moved")
	}
}

func TestRewrapLeavesARowThatChangedUnderIt(t *testing.T) {
	f := newRewrapFixture(t)
	legacy := f.sealLegacy(t, "whsec_legacy")
	store := &memorySecrets{stale: true, rows: []domain.StoredSecret{{SubscriptionID: ids.NewV7(), Version: 1, Ciphertext: legacy}}}
	if err := NewRewrapSecrets(store, f.cipher, discardLogger()).Execute(f.ctx); err != nil {
		t.Fatal(err)
	}
	if store.rows[0].Ciphertext != legacy {
		t.Error("a row that changed under the rewrap was overwritten")
	}
}

func TestRewrapNeedsATenantAndSurfacesStoreErrors(t *testing.T) {
	f := newRewrapFixture(t)
	if err := NewRewrapSecrets(&memorySecrets{}, f.cipher, discardLogger()).Execute(context.Background()); err == nil {
		t.Fatal("Execute ran without a tenant")
	}
	boom := errors.New("boom")
	if err := NewRewrapSecrets(&memorySecrets{listFail: boom}, f.cipher, discardLogger()).Execute(f.ctx); !errors.Is(err, boom) {
		t.Fatalf("Execute = %v, want the store error", err)
	}
}
