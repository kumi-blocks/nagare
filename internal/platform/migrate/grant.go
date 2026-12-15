package migrate

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
)

func checkAppRole(ctx context.Context, conn *pgx.Conn, role string) error {
	if role == "" {
		return nil
	}
	var ignoresRLS bool
	err := conn.QueryRow(ctx, "SELECT rolsuper OR rolbypassrls FROM pg_roles WHERE rolname = $1", role).Scan(&ignoresRLS)
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("application role %q does not exist", role)
	}
	if err != nil {
		return fmt.Errorf("read application role %q: %w", role, err)
	}
	if ignoresRLS {
		return fmt.Errorf("application role %q is a superuser or has BYPASSRLS, so row level security would not apply to it", role)
	}
	return nil
}

func grantAccess(ctx context.Context, conn *pgx.Conn, schema, role string) error {
	if role == "" {
		return nil
	}
	quotedSchema, quotedRole := pgx.Identifier{schema}.Sanitize(), pgx.Identifier{role}.Sanitize()
	for _, statement := range []string{
		"GRANT USAGE ON SCHEMA " + quotedSchema + " TO " + quotedRole,
		"GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA " + quotedSchema + " TO " + quotedRole,
		"REVOKE ALL ON " + pgx.Identifier{schema, VersionTable}.Sanitize() + " FROM " + quotedRole,
	} {
		if _, err := conn.Exec(ctx, statement); err != nil {
			return err
		}
	}
	return nil
}
