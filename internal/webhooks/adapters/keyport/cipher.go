package keyport

import (
	"context"
	"errors"
	"strings"

	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-keys/go/keys"

	"github.com/kumi-blocks/nagare/internal/webhooks/domain"
)

const (
	Purpose          = "webhook-secret"
	DefaultCipherKey = "nagare-webhook-secrets"
	portPrefix       = "kk1."
)

type LegacyReader interface {
	Decrypt(ctx context.Context, tenantID ids.UUID, ciphertext string) ([]byte, error)
}

type Cipher struct {
	port   keys.Cipher
	legacy map[string]LegacyReader
}

var _ domain.SecretCipher = (*Cipher)(nil)

func NewCipher(port keys.Cipher, legacy map[string]LegacyReader) *Cipher {
	return &Cipher{port: port, legacy: legacy}
}

func (c *Cipher) Encrypt(ctx context.Context, tenantID ids.UUID, plaintext []byte) (string, error) {
	return c.port.Encrypt(ctx, buildContext(tenantID), plaintext)
}

func (c *Cipher) Decrypt(ctx context.Context, tenantID ids.UUID, ciphertext string) ([]byte, error) {
	if strings.HasPrefix(ciphertext, portPrefix) {
		return c.port.Decrypt(ctx, buildContext(tenantID), ciphertext)
	}
	for prefix, reader := range c.legacy {
		if strings.HasPrefix(ciphertext, prefix) {
			return reader.Decrypt(ctx, tenantID, ciphertext)
		}
	}
	return nil, errors.New("keyport: no reader for this ciphertext format")
}

func (c *Cipher) NeedsRewrap(ciphertext string) bool {
	return c.port.NeedsRewrap(ciphertext)
}

func buildContext(tenantID ids.UUID) keys.CipherContext {
	return keys.CipherContext{Purpose: Purpose, TenantID: tenantID.String()}
}
