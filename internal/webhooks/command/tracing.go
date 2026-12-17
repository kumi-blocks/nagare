package command

import (
	"context"

	"github.com/kumi-blocks/libs/kumi-core/go/errs"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

var webhooksTracer = otel.Tracer("github.com/kumi-blocks/nagare/internal/webhooks/command")

func startWebhooksSpan(ctx context.Context, useCase string, opts ...trace.SpanStartOption) (context.Context, trace.Span) {
	return webhooksTracer.Start(ctx, "command."+useCase, opts...)
}

func endWebhooksSpan(span trace.Span, err error) {
	if err != nil {
		if _, isDomain := errs.As(err); isDomain {
			span.AddEvent(err.Error())
		} else {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
		}
	}
	span.End()
}
