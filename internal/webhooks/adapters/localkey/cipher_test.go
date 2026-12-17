package localkey

import (
	"bytes"
	"context"
	"encoding/base64"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/kumi-blocks/libs/kumi-core/go/ids"
)

func newTestCipher(t *testing.T, version int) *Cipher {
	t.Helper()
	c, err := NewCipher(bytes.Repeat([]byte{7}, keySize), version)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestCipherOpensWhatItSealsForTheSameTenant(t *testing.T) {
	c := newTestCipher(t, 1)
	tenant := ids.NewV7()
	sealed, err := c.Encrypt(context.Background(), tenant, []byte("whsec_abc"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(sealed, "local:v1:") {
		t.Fatalf("ciphertext %q has no version prefix", sealed)
	}
	plain, err := c.Decrypt(context.Background(), tenant, sealed)
	if err != nil || string(plain) != "whsec_abc" {
		t.Fatalf("Decrypt = %q, %v", plain, err)
	}
}

func TestCipherUsesAFreshNonceEveryTime(t *testing.T) {
	c := newTestCipher(t, 1)
	tenant := ids.NewV7()
	first, _ := c.Encrypt(context.Background(), tenant, []byte("same"))
	second, _ := c.Encrypt(context.Background(), tenant, []byte("same"))
	if first == second {
		t.Fatal("two encryptions of the same secret gave the same ciphertext")
	}
}

func TestCipherRefusesAnotherTenantsCiphertext(t *testing.T) {
	c := newTestCipher(t, 1)
	sealed, _ := c.Encrypt(context.Background(), ids.NewV7(), []byte("whsec_abc"))
	if _, err := c.Decrypt(context.Background(), ids.NewV7(), sealed); err == nil {
		t.Fatal("another tenant opened the ciphertext")
	}
}

func TestCipherRefusesTamperedOrForeignCiphertext(t *testing.T) {
	c := newTestCipher(t, 1)
	tenant := ids.NewV7()
	sealed, _ := c.Encrypt(context.Background(), tenant, []byte("whsec_abc"))
	raw, _ := base64.StdEncoding.DecodeString(strings.TrimPrefix(sealed, "local:v1:"))
	raw[len(raw)-1] ^= 1
	cases := map[string]string{
		"tampered":      "local:v1:" + base64.StdEncoding.EncodeToString(raw),
		"other version": strings.Replace(sealed, "local:v1:", "local:v2:", 1),
		"vault":         "vault:v1:abc",
		"not base64":    "local:v1:%%%",
		"too short":     "local:v1:" + base64.StdEncoding.EncodeToString([]byte("x")),
	}
	for name, ciphertext := range cases {
		if _, err := c.Decrypt(context.Background(), tenant, ciphertext); err == nil {
			t.Errorf("%s: Decrypt accepted %q", name, ciphertext)
		}
	}
}

func TestCipherDerivesADifferentKeyPerVersion(t *testing.T) {
	tenant := ids.NewV7()
	sealed, _ := newTestCipher(t, 1).Encrypt(context.Background(), tenant, []byte("whsec_abc"))
	forged := strings.Replace(sealed, "local:v1:", "local:v2:", 1)
	if _, err := newTestCipher(t, 2).Decrypt(context.Background(), tenant, forged); err == nil {
		t.Fatal("version 2 opened a version 1 ciphertext")
	}
}

func TestNewCipherFromConfigFailsClosed(t *testing.T) {
	dir := t.TempDir()
	write := func(name, content string) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	cases := map[string]Config{
		"no file":      {KeyVersion: 1},
		"missing file": {KeyFile: filepath.Join(dir, "absent"), KeyVersion: 1},
		"not base64":   {KeyFile: write("text", "not a key"), KeyVersion: 1},
		"short key":    {KeyFile: write("short", base64.StdEncoding.EncodeToString(make([]byte, 16))), KeyVersion: 1},
		"zero version": {KeyFile: write("ok0", base64.StdEncoding.EncodeToString(make([]byte, keySize))), KeyVersion: 0},
	}
	for name, cfg := range cases {
		if _, err := NewCipherFromConfig(cfg); err == nil {
			t.Errorf("%s: NewCipherFromConfig accepted it", name)
		}
	}
	key := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{9}, keySize))
	if _, err := NewCipherFromConfig(Config{KeyFile: write("ok", key+"\n"), KeyVersion: 1}); err != nil {
		t.Fatalf("valid key file: %v", err)
	}
}

func TestErrorsNeverCarryTheKey(t *testing.T) {
	dir := t.TempDir()
	secret := "c2VjcmV0LWtleS1tYXRlcmlhbA=="
	path := filepath.Join(dir, "key")
	if err := os.WriteFile(path, []byte(secret), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err := NewCipherFromConfig(Config{KeyFile: path, KeyVersion: 1})
	if err == nil || strings.Contains(err.Error(), secret) || strings.Contains(err.Error(), "secret-key-material") {
		t.Fatalf("error = %v", err)
	}
}
