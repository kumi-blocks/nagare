package bootstrap

import (
	"encoding/base64"
	"os"
	"path/filepath"
	"testing"

	"github.com/kumi-labs/platform-nagare/internal/webhooks/adapters/localkey"
	"github.com/kumi-labs/platform-nagare/internal/webhooks/adapters/vault"
)

func TestBuildCipherPicksTheConfiguredProvider(t *testing.T) {
	keyFile := filepath.Join(t.TempDir(), "key")
	if err := os.WriteFile(keyFile, []byte(base64.StdEncoding.EncodeToString(make([]byte, 32))), 0o600); err != nil {
		t.Fatal(err)
	}
	local, err := buildCipher(Config{SecretCipher: "local", LocalKey: localkey.Config{KeyFile: keyFile, KeyVersion: 1}})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := local.(*localkey.Cipher); !ok {
		t.Fatalf("local gave %T", local)
	}
	transit, err := buildCipher(Config{SecretCipher: "vault", Vault: vault.Config{Address: "http://vault:8200", Token: "t"}})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := transit.(*vault.CachedCipher); !ok {
		t.Fatalf("vault gave %T", transit)
	}
}

func TestBuildCipherFailsClosed(t *testing.T) {
	cases := map[string]Config{
		"vault without address": {SecretCipher: "vault"},
		"local without key":     {SecretCipher: "local", LocalKey: localkey.Config{KeyVersion: 1}},
		"unknown provider":      {SecretCipher: "plain"},
	}
	for name, cfg := range cases {
		if _, err := buildCipher(cfg); err == nil {
			t.Errorf("%s: buildCipher accepted it", name)
		}
	}
}
