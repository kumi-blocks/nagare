package keyport

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-keys/go/keys/keystest"

	"github.com/kumi-blocks/nagare/internal/webhooks/adapters/localkey"
)

func newLegacyLocal(t *testing.T) *localkey.Cipher {
	t.Helper()
	c, err := localkey.NewCipher(bytes.Repeat([]byte{7}, 32), 1)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestCipherSealsWithThePortAndOpensWhatItSeals(t *testing.T) {
	port, _ := keystest.NewKeys(t, DefaultCipherKey)
	c := NewCipher(port.Cipher(), nil)
	tenant := ids.NewV7()
	sealed, err := c.Encrypt(context.Background(), tenant, []byte("whsec_abc"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(sealed, "kk1."+keystest.ProviderName+".") {
		t.Fatalf("ciphertext %q is not a port envelope", sealed)
	}
	if c.NeedsRewrap(sealed) {
		t.Fatal("a fresh envelope asks for a rewrap")
	}
	plain, err := c.Decrypt(context.Background(), tenant, sealed)
	if err != nil || string(plain) != "whsec_abc" {
		t.Fatalf("Decrypt = %q, %v", plain, err)
	}
	if _, err = c.Decrypt(context.Background(), ids.NewV7(), sealed); err == nil {
		t.Fatal("another tenant opened the secret")
	}
}

func TestCipherReadsLegacySecretsAndAsksToRewrapThem(t *testing.T) {
	port, _ := keystest.NewKeys(t, DefaultCipherKey)
	legacy := newLegacyLocal(t)
	c := NewCipher(port.Cipher(), map[string]LegacyReader{"local:": legacy})
	tenant := ids.NewV7()
	old, err := legacy.Encrypt(context.Background(), tenant, []byte("whsec_old"))
	if err != nil {
		t.Fatal(err)
	}
	plain, err := c.Decrypt(context.Background(), tenant, old)
	if err != nil || string(plain) != "whsec_old" {
		t.Fatalf("Decrypt = %q, %v", plain, err)
	}
	if !c.NeedsRewrap(old) {
		t.Fatal("a legacy secret does not ask for a rewrap")
	}
}

func TestCipherRefusesAFormatWithoutAReader(t *testing.T) {
	port, _ := keystest.NewKeys(t, DefaultCipherKey)
	c := NewCipher(port.Cipher(), nil)
	if _, err := c.Decrypt(context.Background(), ids.NewV7(), "vault:v1:abc"); err == nil {
		t.Fatal("a vault: secret opened without a legacy reader")
	}
}
