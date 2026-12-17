package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/kumi-blocks/libs/kumi-core/go/errs"
	"github.com/kumi-blocks/libs/kumi-core/go/page"
	pgstore "github.com/kumi-blocks/libs/kumi-store/go/postgres"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/kumi-blocks/nagare/internal/webhooks/domain"
)

const instrumentationName = "github.com/kumi-blocks/nagare/internal/webhooks/adapters/postgres"

var tracer = otel.Tracer(instrumentationName)

type txKey struct{}

type Store struct {
	db *pgstore.DB
}

var (
	_ domain.UnitOfWork             = (*Store)(nil)
	_ domain.SubscriptionRepository = (*Store)(nil)
	_ domain.SubscriptionReader     = (*Store)(nil)
	_ domain.DeliveryRepository     = (*Store)(nil)
	_ domain.DeliveryReader         = (*Store)(nil)
	_ domain.SecretStore            = (*Store)(nil)
	_ domain.EventReader            = (*Store)(nil)
)

func NewStore(db *pgstore.DB) *Store {
	return &Store{db: db}
}

func (s *Store) RunInTx(ctx context.Context, fn func(ctx context.Context) error) error {
	if _, ok := ctx.Value(txKey{}).(pgx.Tx); ok {
		return fn(ctx)
	}
	return s.db.InTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		return fn(context.WithValue(ctx, txKey{}, tx))
	})
}

func (s *Store) runOperation(ctx context.Context, operation string, fn func(ctx context.Context, tx pgx.Tx) error, opts ...pgstore.TxOption) error {
	ctx, span := tracer.Start(ctx, "postgres."+operation, trace.WithSpanKind(trace.SpanKindClient))
	defer span.End()
	err := s.runWithTx(ctx, fn, opts...)
	if err != nil {
		if _, isDomain := errs.As(err); isDomain {
			span.AddEvent(err.Error())
		} else {
			span.RecordError(err)
			span.SetStatus(codes.Error, operation)
		}
	}
	return err
}

func (s *Store) runWithTx(ctx context.Context, fn func(ctx context.Context, tx pgx.Tx) error, opts ...pgstore.TxOption) error {
	if tx, ok := ctx.Value(txKey{}).(pgx.Tx); ok {
		return fn(ctx, tx)
	}
	return s.db.InTx(ctx, fn, opts...)
}

func (s *Store) runReadOperation(ctx context.Context, operation string, fn func(ctx context.Context, tx pgx.Tx) error) error {
	return s.runOperation(ctx, operation, fn, pgstore.WithReadOnly())
}

func readAfterID(req page.Request) any {
	if req.After == nil {
		return nil
	}
	return req.After.ID
}
