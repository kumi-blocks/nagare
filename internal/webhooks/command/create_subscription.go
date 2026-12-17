package command

import (
	"context"
	"io"

	"github.com/kumi-blocks/libs/kumi-core/go/clock"
	"github.com/kumi-blocks/libs/kumi-core/go/errs"
	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"

	"github.com/kumi-blocks/nagare/internal/webhooks/domain"
)

const DefaultMaxSubscriptions = 20

type CreateSubscriptionInput struct {
	URL         string
	EventTypes  domain.Filters
	Description string
}

type CreateSubscriptionOutput struct {
	Subscription domain.Subscription
	Secret       domain.Secret
}

type CreateSubscriptionDeps struct {
	UnitOfWork       domain.UnitOfWork
	Subscriptions    domain.SubscriptionRepository
	Audit            domain.AuditTrail
	Cipher           domain.SecretCipher
	Guard            domain.URLGuard
	Catalog          domain.Catalog
	Contracts        domain.Contracts
	IDs              *ids.Generator
	Clock            clock.Clock
	Random           io.Reader
	MaxSubscriptions int
}

type CreateSubscription struct {
	deps CreateSubscriptionDeps
}

func NewCreateSubscription(deps CreateSubscriptionDeps) *CreateSubscription {
	if deps.MaxSubscriptions <= 0 {
		deps.MaxSubscriptions = DefaultMaxSubscriptions
	}
	return &CreateSubscription{deps: deps}
}

func (uc *CreateSubscription) Execute(ctx context.Context, in CreateSubscriptionInput) (out CreateSubscriptionOutput, err error) {
	ctx, span := startWebhooksSpan(ctx, "create_subscription")
	defer func() { endWebhooksSpan(span, err) }()

	tenant, err := tenancy.Require(ctx)
	if err != nil {
		return out, err
	}
	products, err := readContractedProducts(ctx, uc.deps.Contracts)
	if err != nil {
		return out, err
	}
	if err = uc.deps.Catalog.CheckContractedFilters(in.EventTypes, products); err != nil {
		return out, err
	}
	if err = uc.deps.Guard.CheckURL(ctx, in.URL); err != nil {
		return out, err
	}
	secret, err := domain.GenerateSecret(uc.deps.Random)
	if err != nil {
		return out, err
	}
	ciphertext, err := uc.deps.Cipher.Encrypt(ctx, tenant.ID, secret)
	if err != nil {
		return out, err
	}
	id, err := uc.deps.IDs.NewV7()
	if err != nil {
		return out, err
	}
	now := uc.deps.Clock.Now()
	sub := domain.NewSubscription(id, in.URL, in.EventTypes, in.Description, now)
	err = uc.deps.UnitOfWork.RunInTx(ctx, func(ctx context.Context) error {
		count, countErr := uc.deps.Subscriptions.CountSubscriptionsForUpdate(ctx)
		if countErr != nil {
			return countErr
		}
		if count >= uc.deps.MaxSubscriptions {
			return errs.Newf(domain.ErrSubscriptionLimitReached, "a tenant can have at most %d subscriptions", uc.deps.MaxSubscriptions)
		}
		if insertErr := uc.deps.Subscriptions.InsertSubscription(ctx, sub, domain.EncryptedSecret{Version: 1, Ciphertext: ciphertext, CreatedAt: now}); insertErr != nil {
			return insertErr
		}
		return uc.deps.Audit.RecordAudit(ctx, domain.NewSubscriptionAudit(domain.AuditSubscriptionCreated, sub, now))
	})
	if err != nil {
		return out, err
	}
	return CreateSubscriptionOutput{Subscription: sub, Secret: secret}, nil
}
