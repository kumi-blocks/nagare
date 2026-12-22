package command

import (
	"context"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

const (
	DeliveriesMetric      = "nagare_deliveries"
	AttemptDurationMetric = "nagare_delivery_attempt_duration_seconds"
	LatencyMetric         = "nagare_delivery_latency_seconds"
	DeadMetric            = "nagare_deliveries_dead"
)

// dispatchMetrics has no tenant label: the cardinality would grow with the tenants. The tenant is on the span and the log.
type dispatchMetrics struct {
	attempts metric.Int64Counter
	duration metric.Float64Histogram
	latency  metric.Float64Histogram
	dead     metric.Int64Counter
}

func newDispatchMetrics() (dispatchMetrics, error) {
	meter := otel.Meter("github.com/kumi-blocks/nagare/internal/webhooks/command")
	attempts, err := meter.Int64Counter(DeliveriesMetric, metric.WithDescription("Delivery attempts by result: delivered, retry or dead."))
	if err != nil {
		return dispatchMetrics{}, err
	}
	duration, err := meter.Float64Histogram(AttemptDurationMetric, metric.WithUnit("s"), metric.WithDescription("Duration of one call to a subscription endpoint."))
	if err != nil {
		return dispatchMetrics{}, err
	}
	latency, err := meter.Float64Histogram(LatencyMetric, metric.WithUnit("s"), metric.WithDescription("Time from the event to its successful delivery."))
	if err != nil {
		return dispatchMetrics{}, err
	}
	dead, err := meter.Int64Counter(DeadMetric, metric.WithDescription("Deliveries that became dead, by reason: attempts, expired or extension_off."))
	if err != nil {
		return dispatchMetrics{}, err
	}
	return dispatchMetrics{attempts: attempts, duration: duration, latency: latency, dead: dead}, nil
}

func (m dispatchMetrics) recordAttempt(ctx context.Context, result string, duration time.Duration) {
	m.attempts.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
	m.duration.Record(ctx, duration.Seconds())
}

func (m dispatchMetrics) recordLatency(ctx context.Context, eventTime, deliveredAt time.Time) {
	m.latency.Record(ctx, deliveredAt.Sub(eventTime).Seconds())
}

func (m dispatchMetrics) recordDead(ctx context.Context, reason string, count int) {
	if count > 0 {
		m.dead.Add(ctx, int64(count), metric.WithAttributes(attribute.String("reason", reason)))
	}
}
