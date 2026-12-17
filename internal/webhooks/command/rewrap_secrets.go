package command

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"

	"github.com/kumi-blocks/nagare/internal/webhooks/domain"
)

// RewrapSecrets moves the tenant's stored secrets to the current provider and key of the key port: the legacy
// vault: and local: formats, a fallback provider during a migration, and older key versions after a rotation.
type RewrapSecrets struct {
	secrets domain.SecretStore
	cipher  domain.SecretCipher
	logger  *slog.Logger
}

func NewRewrapSecrets(secrets domain.SecretStore, cipher domain.SecretCipher, logger *slog.Logger) *RewrapSecrets {
	return &RewrapSecrets{secrets: secrets, cipher: cipher, logger: logger}
}

func (uc *RewrapSecrets) Execute(ctx context.Context) (err error) {
	ctx, span := startWebhooksSpan(ctx, "rewrap_secrets")
	defer func() { endWebhooksSpan(span, err) }()
	tenant, err := tenancy.Require(ctx)
	if err != nil {
		return err
	}
	stored, err := uc.secrets.ListStoredSecrets(ctx)
	if err != nil {
		return err
	}
	var rewrapped, failed int
	for _, secret := range stored {
		if !uc.cipher.NeedsRewrap(secret.Ciphertext) {
			continue
		}
		replaced, rewrapErr := uc.rewrap(ctx, tenant, secret)
		if rewrapErr != nil {
			failed++
			uc.logger.WarnContext(ctx, "secret rewrap failed", "subscription_id", secret.SubscriptionID.String(), "version", secret.Version, "error", rewrapErr)
			continue
		}
		if replaced {
			rewrapped++
		}
	}
	if rewrapped > 0 {
		uc.logger.InfoContext(ctx, "secrets rewrapped", "count", rewrapped)
	}
	if failed > 0 {
		return fmt.Errorf("rewrap: %d secrets were left in their old format", failed)
	}
	return nil
}

func (uc *RewrapSecrets) rewrap(ctx context.Context, tenant tenancy.Tenant, secret domain.StoredSecret) (bool, error) {
	plaintext, err := uc.cipher.Decrypt(ctx, tenant.ID, secret.Ciphertext)
	if err != nil {
		return false, err
	}
	ciphertext, err := uc.cipher.Encrypt(ctx, tenant.ID, plaintext)
	if err != nil {
		return false, err
	}
	return uc.secrets.ReplaceCiphertext(ctx, secret, ciphertext)
}
