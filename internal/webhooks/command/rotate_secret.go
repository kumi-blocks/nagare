package command

import (
	"context"
	"io"
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/clock"
	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"

	"github.com/kumi-blocks/nagare/internal/webhooks/domain"
)

type RotateSecretInput struct {
	SubscriptionID ids.UUID
	Overlap        time.Duration
}

type RotateSecretOutput struct {
	Secret                  domain.Secret
	PreviousSecretExpiresAt *time.Time
}

type RotateSecret struct {
	uow           domain.UnitOfWork
	subscriptions domain.SubscriptionRepository
	audit         domain.AuditTrail
	cipher        domain.SecretCipher
	clock         clock.Clock
	random        io.Reader
}

func NewRotateSecret(uow domain.UnitOfWork, subscriptions domain.SubscriptionRepository, audit domain.AuditTrail, cipher domain.SecretCipher, c clock.Clock, random io.Reader) *RotateSecret {
	return &RotateSecret{uow: uow, subscriptions: subscriptions, audit: audit, cipher: cipher, clock: c, random: random}
}

func (uc *RotateSecret) Execute(ctx context.Context, in RotateSecretInput) (out RotateSecretOutput, err error) {
	ctx, span := startWebhooksSpan(ctx, "rotate_secret")
	defer func() { endWebhooksSpan(span, err) }()

	tenant, err := tenancy.Require(ctx)
	if err != nil {
		return out, err
	}
	secret, err := domain.GenerateSecret(uc.random)
	if err != nil {
		return out, err
	}
	ciphertext, err := uc.cipher.Encrypt(ctx, tenant.ID, secret)
	if err != nil {
		return out, err
	}
	err = uc.uow.RunInTx(ctx, func(ctx context.Context) error {
		if _, lockErr := uc.subscriptions.LockSubscription(ctx, in.SubscriptionID); lockErr != nil {
			return lockErr
		}
		current, readErr := uc.subscriptions.ReadActiveSecret(ctx, in.SubscriptionID)
		if readErr != nil {
			return readErr
		}
		now := uc.clock.Now()
		rotation := domain.BuildRotation(current, domain.EncryptedSecret{Ciphertext: ciphertext}, in.Overlap, now)
		if rotation.Previous != nil {
			out.PreviousSecretExpiresAt = rotation.Previous.ExpiresAt
		}
		if saveErr := uc.subscriptions.SaveRotation(ctx, in.SubscriptionID, rotation); saveErr != nil {
			return saveErr
		}
		return uc.audit.RecordAudit(ctx, domain.NewSecretRotatedAudit(in.SubscriptionID, in.Overlap, now))
	})
	if err != nil {
		return RotateSecretOutput{}, err
	}
	out.Secret = secret
	return out, nil
}
