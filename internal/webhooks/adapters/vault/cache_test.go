package vault

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/kumi-labs/kumi-core/go/ids"
)

type countingCipher struct {
	decrypts int
	fail     bool
}

func (c *countingCipher) Encrypt(context.Context, ids.UUID, []byte) (string, error) {
	return "vault:v1:x", nil
}

func (c *countingCipher) Decrypt(context.Context, ids.UUID, string) ([]byte, error) {
	c.decrypts++
	if c.fail {
		return nil, errors.New("vault down")
	}
	return []byte("plain"), nil
}

func TestCachedCipherCallsTheProviderOncePerTTL(t *testing.T) {
	inner := &countingCipher{}
	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	cache := NewCachedCipher(inner, time.Minute, func() time.Time { return now })
	tenant, other := ids.NewV7(), ids.NewV7()
	for range 3 {
		if _, err := cache.Decrypt(context.Background(), tenant, "vault:v1:a"); err != nil {
			t.Fatal(err)
		}
	}
	if inner.decrypts != 1 {
		t.Fatalf("decrypts = %d, want 1", inner.decrypts)
	}
	_, _ = cache.Decrypt(context.Background(), other, "vault:v1:a")
	if inner.decrypts != 2 {
		t.Fatalf("another tenant shares the entry: decrypts = %d", inner.decrypts)
	}
	now = now.Add(time.Minute)
	_, _ = cache.Decrypt(context.Background(), tenant, "vault:v1:a")
	if inner.decrypts != 3 {
		t.Fatalf("entry outlived its ttl: decrypts = %d", inner.decrypts)
	}
}

func TestCachedCipherDoesNotKeepFailures(t *testing.T) {
	inner := &countingCipher{fail: true}
	cache := NewCachedCipher(inner, time.Minute, time.Now)
	tenant := ids.NewV7()
	if _, err := cache.Decrypt(context.Background(), tenant, "vault:v1:a"); err == nil {
		t.Fatal("want the provider error")
	}
	inner.fail = false
	if _, err := cache.Decrypt(context.Background(), tenant, "vault:v1:a"); err != nil {
		t.Fatal(err)
	}
}
