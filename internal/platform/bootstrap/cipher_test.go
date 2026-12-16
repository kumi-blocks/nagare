package bootstrap

import (
	"context"
	"encoding/base64"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/kumi-labs/kumi-core/go/ids"

	"github.com/kumi-labs/platform-nagare/internal/webhooks/adapters/localkey"
	"github.com/kumi-labs/platform-nagare/internal/webhooks/adapters/vault"
)

func buildLookup(env map[string]string) func(string) (string, bool) {
	return func(name string) (string, bool) {
		value, ok := env[name]
		return value, ok
	}
}

func writeLocalPortKey(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	keyDir := filepath.Join(dir, "nagare-webhook-secrets")
	if err := os.MkdirAll(keyDir, 0o700); err != nil {
		t.Fatal(err)
	}
	key := base64.StdEncoding.EncodeToString(make([]byte, 32))
	if err := os.WriteFile(filepath.Join(keyDir, "v1"), []byte(key), 0o600); err != nil {
		t.Fatal(err)
	}
	return dir
}

func TestBuildCipherSealsWithTheKeyPortAndReadsLegacySecrets(t *testing.T) {
	legacyKey := filepath.Join(t.TempDir(), "key")
	if err := os.WriteFile(legacyKey, []byte(base64.StdEncoding.EncodeToString(make([]byte, 32))), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := Config{LocalKey: localkey.Config{KeyFile: legacyKey, KeyVersion: 1}}
	lookup := buildLookup(map[string]string{"KEYS_PROVIDER": "local", "KEYS_LOCAL_DIR": writeLocalPortKey(t)})
	cipher, err := buildCipher(context.Background(), cfg, lookup)
	if err != nil {
		t.Fatal(err)
	}
	tenant := ids.NewV7()
	sealed, err := cipher.Encrypt(context.Background(), tenant, []byte("whsec_new"))
	if err != nil || !strings.HasPrefix(sealed, "kk1.local.") {
		t.Fatalf("Encrypt = %q, %v", sealed, err)
	}
	legacy, err := localkey.NewCipherFromConfig(cfg.LocalKey)
	if err != nil {
		t.Fatal(err)
	}
	old, err := legacy.Encrypt(context.Background(), tenant, []byte("whsec_old"))
	if err != nil {
		t.Fatal(err)
	}
	plain, err := cipher.Decrypt(context.Background(), tenant, old)
	if err != nil || string(plain) != "whsec_old" {
		t.Fatalf("Decrypt of a legacy secret = %q, %v", plain, err)
	}
}

func TestBuildCipherFailsClosed(t *testing.T) {
	localDir := writeLocalPortKey(t)
	cases := map[string]struct {
		cfg Config
		env map[string]string
	}{
		"no provider":           {env: map[string]string{}},
		"unknown provider":      {env: map[string]string{"KEYS_PROVIDER": "plain"}},
		"legacy vault no token": {cfg: Config{Vault: vault.Config{Address: "http://vault:8200"}}, env: map[string]string{"KEYS_PROVIDER": "local", "KEYS_LOCAL_DIR": localDir}},
		"legacy key missing":    {cfg: Config{LocalKey: localkey.Config{KeyFile: filepath.Join(localDir, "missing"), KeyVersion: 1}}, env: map[string]string{"KEYS_PROVIDER": "local", "KEYS_LOCAL_DIR": localDir}},
	}
	for name, tc := range cases {
		if _, err := buildCipher(context.Background(), tc.cfg, buildLookup(tc.env)); err == nil {
			t.Errorf("%s: buildCipher accepted it", name)
		}
	}
}
