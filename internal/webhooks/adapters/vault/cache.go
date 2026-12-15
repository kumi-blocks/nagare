package vault

import (
	"context"
	"sync"
	"time"

	"github.com/kumi-labs/kumi-core/go/ids"

	"github.com/kumi-labs/platform-nagare/internal/webhooks/domain"
)

const (
	DefaultCacheTTL = 5 * time.Minute
	maxCacheEntries = 10_000
)

type cacheKey struct {
	tenantID   ids.UUID
	ciphertext string
}

type cacheEntry struct {
	plaintext []byte
	expiresAt time.Time
}

type CachedCipher struct {
	inner domain.SecretCipher
	ttl   time.Duration
	now   func() time.Time

	mu      sync.Mutex
	entries map[cacheKey]cacheEntry
}

var _ domain.SecretCipher = (*CachedCipher)(nil)

func NewCachedCipher(inner domain.SecretCipher, ttl time.Duration, now func() time.Time) *CachedCipher {
	if ttl <= 0 {
		ttl = DefaultCacheTTL
	}
	return &CachedCipher{inner: inner, ttl: ttl, now: now, entries: map[cacheKey]cacheEntry{}}
}

func (c *CachedCipher) Encrypt(ctx context.Context, tenantID ids.UUID, plaintext []byte) (string, error) {
	return c.inner.Encrypt(ctx, tenantID, plaintext)
}

func (c *CachedCipher) Decrypt(ctx context.Context, tenantID ids.UUID, ciphertext string) ([]byte, error) {
	key := cacheKey{tenantID: tenantID, ciphertext: ciphertext}
	now := c.now()
	c.mu.Lock()
	entry, ok := c.entries[key]
	c.mu.Unlock()
	if ok && now.Before(entry.expiresAt) {
		return entry.plaintext, nil
	}
	plaintext, err := c.inner.Decrypt(ctx, tenantID, ciphertext)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.entries) >= maxCacheEntries {
		c.dropExpired(now)
	}
	if len(c.entries) < maxCacheEntries {
		c.entries[key] = cacheEntry{plaintext: plaintext, expiresAt: now.Add(c.ttl)}
	}
	return plaintext, nil
}

func (c *CachedCipher) dropExpired(now time.Time) {
	for key, entry := range c.entries {
		if !now.Before(entry.expiresAt) {
			delete(c.entries, key)
		}
	}
}
