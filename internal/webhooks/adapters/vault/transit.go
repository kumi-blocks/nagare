package vault

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/kumi-labs/kumi-core/go/ids"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

	"github.com/kumi-labs/platform-nagare/internal/webhooks/domain"
)

const (
	DefaultKey       = "nagare-webhook-secrets"
	DefaultMount     = "transit"
	requestTimeout   = 5 * time.Second
	ciphertextPrefix = "vault:"
	maxResponseBytes = 64 << 10
)

type Config struct {
	Address string `env:"NAGARE_VAULT_ADDRESS"`
	Token   string `env:"NAGARE_VAULT_TOKEN"`
	Mount   string `env:"NAGARE_VAULT_TRANSIT_MOUNT" envDefault:"transit"`
	Key     string `env:"NAGARE_VAULT_TRANSIT_KEY" envDefault:"nagare-webhook-secrets"`
}

type TransitCipher struct {
	base   *url.URL
	token  string
	mount  string
	key    string
	client *http.Client
}

var _ domain.SecretCipher = (*TransitCipher)(nil)

func NewTransitCipher(cfg Config) (*TransitCipher, error) {
	if cfg.Address == "" || cfg.Token == "" {
		return nil, errors.New("vault: NAGARE_VAULT_ADDRESS and NAGARE_VAULT_TOKEN are required")
	}
	base, err := url.Parse(strings.TrimSuffix(cfg.Address, "/"))
	if err != nil {
		return nil, fmt.Errorf("vault: parse address: %w", err)
	}
	mount, key := cfg.Mount, cfg.Key
	if mount == "" {
		mount = DefaultMount
	}
	if key == "" {
		key = DefaultKey
	}
	return &TransitCipher{
		base:   base,
		token:  cfg.Token,
		mount:  mount,
		key:    key,
		client: &http.Client{Timeout: requestTimeout, Transport: otelhttp.NewTransport(http.DefaultTransport)},
	}, nil
}

func (c *TransitCipher) Encrypt(ctx context.Context, tenantID ids.UUID, plaintext []byte) (string, error) {
	var out struct {
		Data struct {
			Ciphertext string `json:"ciphertext"`
		} `json:"data"`
	}
	err := c.callTransit(ctx, "encrypt", map[string]string{
		"plaintext": base64.StdEncoding.EncodeToString(plaintext),
		"context":   encodeContext(tenantID),
	}, &out)
	if err != nil {
		return "", err
	}
	if !strings.HasPrefix(out.Data.Ciphertext, ciphertextPrefix) {
		return "", errors.New("vault: encrypt answered no ciphertext")
	}
	return out.Data.Ciphertext, nil
}

func (c *TransitCipher) Decrypt(ctx context.Context, tenantID ids.UUID, ciphertext string) ([]byte, error) {
	if !strings.HasPrefix(ciphertext, ciphertextPrefix) {
		return nil, errors.New("vault: ciphertext was not made by vault transit")
	}
	var out struct {
		Data struct {
			Plaintext string `json:"plaintext"`
		} `json:"data"`
	}
	if err := c.callTransit(ctx, "decrypt", map[string]string{"ciphertext": ciphertext, "context": encodeContext(tenantID)}, &out); err != nil {
		return nil, err
	}
	plaintext, err := base64.StdEncoding.DecodeString(out.Data.Plaintext)
	if err != nil {
		return nil, fmt.Errorf("vault: decode plaintext: %w", err)
	}
	return plaintext, nil
}

func (c *TransitCipher) callTransit(ctx context.Context, operation string, body map[string]string, out any) error {
	payload, err := json.Marshal(body)
	if err != nil {
		return err
	}
	endpoint := c.base.JoinPath("v1", c.mount, operation, c.key)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint.String(), bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("X-Vault-Token", c.token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.client.Do(req)
	if err != nil {
		return fmt.Errorf("vault: %s: %w", operation, err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	if err != nil {
		return fmt.Errorf("vault: read %s answer: %w", operation, err)
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("vault: %s answered %d", operation, resp.StatusCode)
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return fmt.Errorf("vault: decode %s answer: %w", operation, err)
	}
	return nil
}

func encodeContext(tenantID ids.UUID) string {
	return base64.StdEncoding.EncodeToString([]byte(tenantID.String()))
}
