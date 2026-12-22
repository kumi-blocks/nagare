package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/kumi-blocks/libs/kumi-auth/go/auth"
	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-events/go/auditfact"
	"github.com/kumi-blocks/libs/kumi-events/go/cloudevent"
	"github.com/kumi-blocks/libs/kumi-store/go/outbox"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"

	"github.com/kumi-blocks/nagare/internal/webhooks/domain"
)

// AuditProduct names the audit facts (nagare.audit.recorded.v1 on nagare.audit.v1) and the system actor of the
// changes no token made, such as the dispatch disabling a subscription.
const AuditProduct = "nagare"

var (
	_ domain.AuditTrail = (*Store)(nil)

	errAuditOutsideTx = errors.New("postgres: an audit fact is written only in the transaction of its change")
)

func (s *Store) RecordAudit(ctx context.Context, record domain.AuditRecord) error {
	if _, ok := ctx.Value(txKey{}).(pgx.Tx); !ok {
		return errAuditOutsideTx
	}
	return s.runOperation(ctx, "record_audit", func(ctx context.Context, tx pgx.Tx) error {
		tenant, err := tenancy.Require(ctx)
		if err != nil {
			return err
		}
		headers, err := cloudevent.BuildHeaders(ctx, auth.BuildEventActor(ctx, AuditProduct))
		if err != nil {
			return err
		}
		message, err := auditfact.BuildMessage(AuditProduct, tenant.ID, buildFact(ctx, record), headers)
		if err != nil {
			return err
		}
		return outbox.Write(ctx, tx, message)
	})
}

func buildFact(ctx context.Context, record domain.AuditRecord) auditfact.Fact {
	return auditfact.Fact{
		ID:         ids.NewV7(),
		ActorLabel: auth.ReadActorLabel(ctx),
		ClientIP:   auth.ReadClientIP(ctx),
		Action:     record.Action,
		TargetType: record.TargetType,
		TargetID:   record.TargetID,
		Result:     auditfact.ResultSuccess,
		Reason:     record.Reason,
		Version:    record.Version,
		Details:    record.Details,
		OccurredAt: record.OccurredAt,
	}
}
