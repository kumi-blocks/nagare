package localkey

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"

	"github.com/kumi-labs/kumi-core/go/ids"

	"github.com/kumi-labs/platform-nagare/internal/webhooks/domain"
)

const (
	keySize          = 32
	ciphertextPrefix = "local:v"
	hkdfInfoPrefix   = "kumi-nagare/webhook-secret/"
)

type Config struct {
	KeyFile    string `env:"NAGARE_SECRET_KEY_FILE"`
	KeyVersion int    `env:"NAGARE_SECRET_KEY_VERSION" envDefault:"1"`
}

// Cipher seals webhook secrets with AES-256-GCM under a key derived per tenant (HKDF-SHA256) from one master key.
// The ciphertext is local:v<version>:<base64(nonce|sealed)>. Only the loaded version decrypts: changing
// NAGARE_SECRET_KEY_VERSION leaves every stored secret unreadable until a keyring exists (KUM-81).
type Cipher struct {
	master  []byte
	version int
	prefix  string
}

var _ domain.SecretCipher = (*Cipher)(nil)

func NewCipherFromConfig(cfg Config) (*Cipher, error) {
	if cfg.KeyFile == "" {
		return nil, errors.New("localkey: NAGARE_SECRET_KEY_FILE is required with NAGARE_SECRET_CIPHER=local")
	}
	raw, err := os.ReadFile(cfg.KeyFile)
	if err != nil {
		return nil, fmt.Errorf("localkey: read NAGARE_SECRET_KEY_FILE: %w", err)
	}
	master, err := base64.StdEncoding.DecodeString(string(bytes.TrimSpace(raw)))
	if err != nil {
		return nil, errors.New("localkey: NAGARE_SECRET_KEY_FILE must hold the base64 of 32 random bytes")
	}
	return NewCipher(master, cfg.KeyVersion)
}

func NewCipher(master []byte, version int) (*Cipher, error) {
	if len(master) != keySize {
		return nil, fmt.Errorf("localkey: the master key has %d bytes, want %d", len(master), keySize)
	}
	if version < 1 {
		return nil, errors.New("localkey: NAGARE_SECRET_KEY_VERSION must be 1 or more")
	}
	return &Cipher{
		master:  bytes.Clone(master),
		version: version,
		prefix:  ciphertextPrefix + strconv.Itoa(version) + ":",
	}, nil
}

func (c *Cipher) Encrypt(_ context.Context, tenantID ids.UUID, plaintext []byte) (string, error) {
	aead, err := c.buildAEAD(tenantID)
	if err != nil {
		return "", err
	}
	nonce := make([]byte, aead.NonceSize(), aead.NonceSize()+len(plaintext)+aead.Overhead())
	if _, err = rand.Read(nonce); err != nil {
		return "", fmt.Errorf("localkey: nonce: %w", err)
	}
	sealed := aead.Seal(nonce, nonce, plaintext, []byte(tenantID.String()))
	return c.prefix + base64.StdEncoding.EncodeToString(sealed), nil
}

func (c *Cipher) Decrypt(_ context.Context, tenantID ids.UUID, ciphertext string) ([]byte, error) {
	encoded, ok := strings.CutPrefix(ciphertext, c.prefix)
	if !ok {
		return nil, errors.New("localkey: ciphertext is not of the loaded key version")
	}
	sealed, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return nil, errors.New("localkey: ciphertext is not base64")
	}
	aead, err := c.buildAEAD(tenantID)
	if err != nil {
		return nil, err
	}
	if len(sealed) < aead.NonceSize()+aead.Overhead() {
		return nil, errors.New("localkey: ciphertext is too short")
	}
	nonce, body := sealed[:aead.NonceSize()], sealed[aead.NonceSize():]
	plaintext, err := aead.Open(nil, nonce, body, []byte(tenantID.String()))
	if err != nil {
		return nil, errors.New("localkey: ciphertext does not open with this key and tenant")
	}
	return plaintext, nil
}

func (c *Cipher) buildAEAD(tenantID ids.UUID) (cipher.AEAD, error) {
	info := hkdfInfoPrefix + "v" + strconv.Itoa(c.version) + "/" + tenantID.String()
	key, err := hkdf.Key(sha256.New, c.master, nil, info, keySize)
	if err != nil {
		return nil, fmt.Errorf("localkey: derive tenant key: %w", err)
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(block)
}
