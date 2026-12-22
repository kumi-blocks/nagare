package domain

import (
	"context"
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-core/go/page"
)

type UnitOfWork interface {
	RunInTx(ctx context.Context, fn func(ctx context.Context) error) error
}

// AuditTrail writes an audit fact in the transaction of the change it records, so both commit or neither does; it
// refuses a call outside UnitOfWork.RunInTx.
type AuditTrail interface {
	RecordAudit(ctx context.Context, record AuditRecord) error
}

type SubscriptionRepository interface {
	// CountSubscriptionsForUpdate serializes the creations of a tenant and counts its subscriptions.
	CountSubscriptionsForUpdate(ctx context.Context) (int, error)
	InsertSubscription(ctx context.Context, s Subscription, secret EncryptedSecret) error
	LockSubscription(ctx context.Context, id ids.UUID) (Subscription, error)
	UpdateSubscription(ctx context.Context, s Subscription) error
	DeleteSubscription(ctx context.Context, id ids.UUID) error
	ReadActiveSecret(ctx context.Context, subscriptionID ids.UUID) (EncryptedSecret, error)
	SaveRotation(ctx context.Context, subscriptionID ids.UUID, rotation SecretRotation) error
	ListReceivers(ctx context.Context, eventTime time.Time) ([]Subscription, error)
	// DisableSubscription turns an active or paused subscription off; it is false when it already was.
	DisableSubscription(ctx context.Context, id ids.UUID, reason DisabledReason, now time.Time) (Subscription, bool, error)
}

type SubscriptionReader interface {
	GetSubscription(ctx context.Context, id ids.UUID) (Subscription, error)
	ListSubscriptions(ctx context.Context, req page.Request) ([]Subscription, error)
}

// SecretCipher encrypts the signing secrets at rest through the key port (ADR-0032); the ciphertext names its provider.
type SecretCipher interface {
	Encrypt(ctx context.Context, tenantID ids.UUID, plaintext []byte) (string, error)
	Decrypt(ctx context.Context, tenantID ids.UUID, ciphertext string) ([]byte, error)
	NeedsRewrap(ciphertext string) bool
}

type StoredSecret struct {
	SubscriptionID ids.UUID
	Version        int
	Ciphertext     string
}

type SecretStore interface {
	ListStoredSecrets(ctx context.Context) ([]StoredSecret, error)
	ReplaceCiphertext(ctx context.Context, secret StoredSecret, ciphertext string) (bool, error)
}

type ClaimRequest struct {
	Now              time.Time
	Lease            time.Duration
	Limit            int
	MaxInFlight      int
	CircuitThreshold int
}

type ReplayRequest struct {
	SubscriptionID ids.UUID
	Since          time.Time
	Until          time.Time
	Limit          int
	Now            time.Time
	ExpiresAt      time.Time
}

type DeliveryRepository interface {
	InsertEvent(ctx context.Context, e Event) (bool, error)
	InsertDeliveries(ctx context.Context, deliveries []Delivery) (int, error)
	ClaimDueDeliveries(ctx context.Context, req ClaimRequest) ([]DueDelivery, error)
	// RecordAttempt saves an attempt and the delivery's new state. It is false when the delivery is gone or no
	// longer pending (the subscription was deleted).
	RecordAttempt(ctx context.Context, result AttemptResult) (bool, error)
	MarkEndpointHealthy(ctx context.Context, subscriptionID ids.UUID) error
	// CountEndpointFailure adds a failure to the streak of the subscription; a silence longer than gap since the
	// previous failure starts a new streak.
	CountEndpointFailure(ctx context.Context, subscriptionID ids.UUID, now time.Time, gap time.Duration) (EndpointFailure, error)
	BlockEndpoint(ctx context.Context, subscriptionID ids.UUID, until time.Time) error
	ExpireDeliveries(ctx context.Context, now time.Time) (int, error)
	// EndPendingDeliveries turns dead, with reason as the last error, the pending deliveries created up to now that no
	// worker is sending; one created later is of a tenant that turned Nagare on again.
	EndPendingDeliveries(ctx context.Context, now time.Time, reason string) (int, error)
	RequeueDelivery(ctx context.Context, subscriptionID, deliveryID ids.UUID, now, expiresAt time.Time) (Delivery, error)
	RequeueDeadDeliveries(ctx context.Context, req ReplayRequest) (int, error)
	PurgeBefore(ctx context.Context, cutoff time.Time) (int, error)
	ListRecoverableEvents(ctx context.Context, q RecoverQuery) ([]Event, error)
	// RequeueEventDeliveries creates the deliveries that do not exist and sends again the ones that are not
	// pending, with a fresh attempt count and expiry; it returns how many it changed.
	RequeueEventDeliveries(ctx context.Context, deliveries []Delivery) (int, error)
	// RedeliverEvent is RequeueEventDeliveries for one delivery that also moves a pending one to now; a delivery
	// being sent is ErrDeliveryNotRetryable.
	RedeliverEvent(ctx context.Context, delivery Delivery, now time.Time) (Delivery, error)
	CloseCircuit(ctx context.Context, subscriptionID ids.UUID) error
}

type EventReader interface {
	ReadEventStream(ctx context.Context, q StreamQuery) (StreamPage, error)
	GetEvent(ctx context.Context, id ids.UUID, cutoff time.Time) (Event, error)
}

type DeliveryFilter struct {
	SubscriptionID ids.UUID
	Status         DeliveryStatus
}

type DeliveryReader interface {
	GetDelivery(ctx context.Context, subscriptionID, deliveryID ids.UUID) (Delivery, []Attempt, error)
	ListDeliveries(ctx context.Context, filter DeliveryFilter, req page.Request) ([]Delivery, error)
}

// WebhookRequest is one signed POST to a subscription endpoint.
type WebhookRequest struct {
	URL     string
	Headers map[string]string
	Body    []byte
}

type EndpointSender interface {
	Send(ctx context.Context, req WebhookRequest) AttemptOutcome
}

// URLGuard refuses endpoints Nagare must not call: not https, odd ports, user info, or hosts that resolve to
// private, loopback, link-local or other reserved addresses.
type URLGuard interface {
	CheckURL(ctx context.Context, rawURL string) error
}
