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
	cipher        domain.SecretCipher
	clock         clock.Clock
	random        io.Reader
}

func NewRotateSecret(uow domain.UnitOfWork, subscriptions domain.SubscriptionRepository, cipher domain.SecretCipher, c clock.Clock, random io.Reader) *RotateSecret {
	return &RotateSecret{uow: uow, subscriptions: subscriptions, cipher: cipher, clock: c, random: random}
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
		rotation := domain.BuildRotation(current, domain.EncryptedSecret{Ciphertext: ciphertext}, in.Overlap, uc.clock.Now())
		if rotation.Previous != nil {
			out.PreviousSecretExpiresAt = rotation.Previous.ExpiresAt
		}
		return uc.subscriptions.SaveRotation(ctx, in.SubscriptionID, rotation)
	})
	if err != nil {
		return RotateSecretOutput{}, err
	}
	out.Secret = secret
	return out, nil
}
