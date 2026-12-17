package command

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/clock"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/kumi-blocks/nagare/internal/webhooks/domain"
)

const (
	DefaultLease       = 30 * time.Second
	DefaultMaxInFlight = 4
	recordTimeout      = 10 * time.Second
	resultDelivered    = "delivered"
	resultRetry        = "retry"
	resultDead         = "dead"
)

var (
	traceContext = propagation.TraceContext{}
	// errSigningSecretUnavailable is what the client sees when Nagare could not decrypt the secret: the attempt
	// follows the retry schedule, and the endpoint's circuit is left alone.
	errSigningSecretUnavailable = errors.New("signing secret unavailable in Nagare, not sent")
)

type DispatchConfig struct {
	Policy      domain.RetryPolicy
	Disable     domain.DisablePolicy
	Lease       time.Duration
	MaxInFlight int
	UserAgent   string
}

type DispatchDeps struct {
	Deliveries domain.DeliveryRepository
	Disabler   *DisableSubscription
	Cipher     domain.SecretCipher
	Sender     domain.EndpointSender
	Clock      clock.Clock
	Random     func() float64
	Slots      chan struct{}
	Logger     *slog.Logger
}

// DispatchDeliveries leases the due deliveries of the tenant in the context, sends them outside any transaction
// and records each result in its own (ADR-0020). A worker that dies between the call and the record leaves the
// lease to expire, so the delivery is sent again with the same webhook-id.
type DispatchDeliveries struct {
	deps    DispatchDeps
	cfg     DispatchConfig
	metrics dispatchMetrics
}

func NewDispatchDeliveries(deps DispatchDeps, cfg DispatchConfig) (*DispatchDeliveries, error) {
	if deps.Slots == nil || cap(deps.Slots) == 0 {
		return nil, errors.New("webhooks: dispatch needs at least one slot")
	}
	if deps.Disabler == nil {
		return nil, errors.New("webhooks: dispatch needs the subscription disabler")
	}
	if cfg.Lease <= 0 {
		cfg.Lease = DefaultLease
	}
	if cfg.MaxInFlight <= 0 {
		cfg.MaxInFlight = DefaultMaxInFlight
	}
	metrics, err := newDispatchMetrics()
	if err != nil {
		return nil, err
	}
	return &DispatchDeliveries{deps: deps, cfg: cfg, metrics: metrics}, nil
}

// Execute sends one batch and returns how many deliveries it claimed.
func (uc *DispatchDeliveries) Execute(ctx context.Context) (int, error) {
	tenant, err := tenancy.Require(ctx)
	if err != nil {
		return 0, err
	}
	acquired := uc.acquireSlots()
	if acquired == 0 {
		return 0, nil
	}
	due, err := uc.deps.Deliveries.ClaimDueDeliveries(ctx, domain.ClaimRequest{
		Now:              uc.deps.Clock.Now(),
		Lease:            uc.cfg.Lease,
		Limit:            acquired,
		MaxInFlight:      uc.cfg.MaxInFlight,
		CircuitThreshold: uc.cfg.Policy.CircuitThreshold,
	})
	uc.releaseSlots(acquired - len(due))
	if err != nil {
		return 0, err
	}
	var wg sync.WaitGroup
	for _, d := range due {
		wg.Go(func() {
			defer uc.releaseSlots(1)
			uc.deliver(ctx, tenant, d)
		})
	}
	wg.Wait()
	return len(due), nil
}

func (uc *DispatchDeliveries) acquireSlots() int {
	acquired := 0
	for acquired < cap(uc.deps.Slots) {
		select {
		case uc.deps.Slots <- struct{}{}:
			acquired++
		default:
			return acquired
		}
	}
	return acquired
}

func (uc *DispatchDeliveries) releaseSlots(n int) {
	for range n {
		<-uc.deps.Slots
	}
}

func (uc *DispatchDeliveries) deliver(ctx context.Context, tenant tenancy.Tenant, due domain.DueDelivery) {
	d := due.Delivery
	ctx, span := startWebhooksSpan(restoreEventTrace(ctx, due.Event.TraceParent), "dispatch_delivery",
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(
			attribute.String("kumi.tenant_id", tenant.ID.String()),
			attribute.String("nagare.subscription_id", d.SubscriptionID.String()),
			attribute.String("nagare.delivery_id", d.ID.String()),
			attribute.String("messaging.message.id", d.EventID.String()),
			attribute.Int("nagare.attempt", d.Attempts+1),
		))
	var err error
	defer func() { endWebhooksSpan(span, err) }()
	logger := uc.deps.Logger.With("tenant_id", tenant.ID.String(), "subscription_id", d.SubscriptionID.String(),
		"delivery_id", d.ID.String(), "event_id", d.EventID.String(), "attempt", d.Attempts+1)

	req, err := uc.buildRequest(ctx, tenant, due)
	if err != nil {
		logger.WarnContext(ctx, "delivery not sent, signing secret unavailable", "error", err)
		err = uc.record(context.WithoutCancel(ctx), due, domain.AttemptOutcome{Err: errSigningSecretUnavailable}, logger)
		return
	}
	outcome := uc.deps.Sender.Send(ctx, req)
	if ctx.Err() != nil {
		logger.InfoContext(ctx, "delivery interrupted by shutdown, lease left to expire")
		return
	}
	span.SetAttributes(attribute.Int("http.response.status_code", outcome.ResponseStatus))
	if err = uc.record(context.WithoutCancel(ctx), due, outcome, logger); err != nil {
		logger.ErrorContext(ctx, "delivery result not recorded", "error", err)
	}
}

func (uc *DispatchDeliveries) buildRequest(ctx context.Context, tenant tenancy.Tenant, due domain.DueDelivery) (domain.WebhookRequest, error) {
	secrets := make([]domain.Secret, 0, len(due.Secrets))
	for _, encrypted := range due.Secrets {
		plaintext, err := uc.deps.Cipher.Decrypt(ctx, tenant.ID, encrypted.Ciphertext)
		if err != nil {
			return domain.WebhookRequest{}, err
		}
		secrets = append(secrets, plaintext)
	}
	if len(secrets) == 0 {
		return domain.WebhookRequest{}, errors.New("webhooks: subscription has no active secret")
	}
	body, err := domain.EncodeWebhookBody(due.Event)
	if err != nil {
		return domain.WebhookRequest{}, err
	}
	return domain.BuildWebhookRequest(due.URL, due.Event, body, secrets, uc.deps.Clock.Now(), uc.cfg.UserAgent), nil
}

func (uc *DispatchDeliveries) record(ctx context.Context, due domain.DueDelivery, outcome domain.AttemptOutcome, logger *slog.Logger) error {
	ctx, cancel := context.WithTimeout(ctx, recordTimeout)
	defer cancel()
	now := uc.deps.Clock.Now()
	result := uc.cfg.Policy.DecideResult(due, outcome, now, uc.deps.Random)
	recorded, err := uc.deps.Deliveries.RecordAttempt(ctx, result)
	if err != nil || !recorded {
		return err
	}
	switch result.Status {
	case domain.DeliveryDelivered:
		uc.metrics.recordAttempt(ctx, resultDelivered, outcome.Duration)
		uc.metrics.recordLatency(ctx, due.Event.Time, now)
		logger.InfoContext(ctx, "delivery sent", "status_code", outcome.ResponseStatus, "duration_ms", outcome.Duration.Milliseconds())
		return uc.deps.Deliveries.MarkEndpointHealthy(ctx, due.Delivery.SubscriptionID)
	case domain.DeliveryDead:
		uc.metrics.recordAttempt(ctx, resultDead, outcome.Duration)
		uc.metrics.recordDead(ctx, "attempts", 1)
		logger.WarnContext(ctx, "delivery dead", "status_code", outcome.ResponseStatus, "error", outcome.DescribeError())
	default:
		uc.metrics.recordAttempt(ctx, resultRetry, outcome.Duration)
		logger.InfoContext(ctx, "delivery failed, will retry", "status_code", outcome.ResponseStatus,
			"error", outcome.DescribeError(), "next_attempt_at", result.NextAttemptAt)
	}
	if errors.Is(outcome.Err, errSigningSecretUnavailable) {
		return nil
	}
	failure, err := uc.countFailure(ctx, due, now, logger)
	if err != nil {
		return err
	}
	return uc.disableIfDue(ctx, due, outcome, failure, now, logger)
}

func (uc *DispatchDeliveries) countFailure(ctx context.Context, due domain.DueDelivery, now time.Time, logger *slog.Logger) (domain.EndpointFailure, error) {
	failure, err := uc.deps.Deliveries.CountEndpointFailure(ctx, due.Delivery.SubscriptionID, now, uc.cfg.Disable.Gap)
	if err != nil {
		return failure, err
	}
	until := uc.cfg.Policy.ComputeBlockedUntil(failure.ConsecutiveFailures, now)
	if until == nil {
		return failure, nil
	}
	logger.WarnContext(ctx, "endpoint failing, probing one delivery at a time", "consecutive_failures", failure.ConsecutiveFailures, "blocked_until", *until)
	return failure, uc.deps.Deliveries.BlockEndpoint(ctx, due.Delivery.SubscriptionID, *until)
}

// disableIfDue turns the subscription off on a 410 Gone or after the failure streak lasted the disable window.
func (uc *DispatchDeliveries) disableIfDue(ctx context.Context, due domain.DueDelivery, outcome domain.AttemptOutcome, failure domain.EndpointFailure, now time.Time, logger *slog.Logger) error {
	reason, ok := uc.cfg.Disable.DecideDisable(outcome, failure, now)
	if !ok {
		return nil
	}
	_, disabled, err := uc.deps.Disabler.Execute(ctx, due.Delivery.SubscriptionID, reason)
	if err != nil || !disabled {
		return err
	}
	logger.WarnContext(ctx, "subscription disabled", "reason", string(reason), "status_code", outcome.ResponseStatus,
		"failing_since", failure.FailingSince, "consecutive_failures", failure.ConsecutiveFailures)
	return nil
}

// restoreEventTrace makes the attempt a child of the event's trace, so one trace shows the write in the block,
// the outbox, the ingest and every attempt, even hours later.
func restoreEventTrace(ctx context.Context, traceParent string) context.Context {
	if traceParent == "" {
		return ctx
	}
	carrier := propagation.MapCarrier{"traceparent": traceParent}
	restored := traceContext.Extract(context.Background(), carrier)
	if !trace.SpanContextFromContext(restored).IsValid() {
		return ctx
	}
	return trace.ContextWithRemoteSpanContext(ctx, trace.SpanContextFromContext(restored))
}
