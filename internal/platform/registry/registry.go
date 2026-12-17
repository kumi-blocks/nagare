// Package registry knows which tenants are provisioned in the Nagare database: the provisioner marks the
// tenant's nagare schema, and the dispatch and cleanup workers read the marks besides the static list.
package registry

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"
)

const (
	markedGroup = "nagare"
	markPrefix  = "kumi.tenant_id="
)

type Registry struct {
	config *pgx.ConnConfig
	static []tenancy.Tenant
}

func New(databaseURL string, static []tenancy.Tenant) (*Registry, error) {
	config, err := pgx.ParseConfig(databaseURL)
	if err != nil {
		return nil, fmt.Errorf("registry: parse database url: %w", err)
	}
	return &Registry{config: config, static: static}, nil
}

// ListTenants returns the static tenants plus every tenant marked in the database, sorted by id.
func (r *Registry) ListTenants(ctx context.Context) ([]tenancy.Tenant, error) {
	conn, err := pgx.ConnectConfig(ctx, r.config.Copy())
	if err != nil {
		return nil, fmt.Errorf("registry: connect database: %w", err)
	}
	defer func() { _ = conn.Close(ctx) }()
	marked, err := ReadMarks(ctx, conn)
	if err != nil {
		return nil, err
	}
	byID := make(map[ids.UUID]tenancy.Tenant, len(r.static)+len(marked))
	for _, t := range r.static {
		byID[t.ID] = t
	}
	for _, t := range marked {
		if _, ok := byID[t.ID]; !ok {
			byID[t.ID] = t
		}
	}
	return slices.SortedFunc(maps.Values(byID), func(a, b tenancy.Tenant) int {
		return bytes.Compare(a.ID[:], b.ID[:])
	}), nil
}

func ReadMarks(ctx context.Context, conn *pgx.Conn) ([]tenancy.Tenant, error) {
	rows, err := conn.Query(ctx, `
		SELECT n.nspname, obj_description(n.oid, 'pg_namespace')
		FROM pg_namespace n
		WHERE n.nspname LIKE '%\_`+markedGroup+`' AND obj_description(n.oid, 'pg_namespace') LIKE '`+markPrefix+`%'`)
	if err != nil {
		return nil, fmt.Errorf("registry: read marks: %w", err)
	}
	defer rows.Close()
	var tenants []tenancy.Tenant
	for rows.Next() {
		var schema, mark string
		if err := rows.Scan(&schema, &mark); err != nil {
			return nil, fmt.Errorf("registry: scan mark: %w", err)
		}
		if t, ok := parseMark(schema, mark); ok {
			tenants = append(tenants, t)
		}
	}
	return tenants, rows.Err()
}

// Mark records that base belongs to tenant. A base already marked for another tenant is refused.
func Mark(ctx context.Context, conn *pgx.Conn, tenant tenancy.Tenant) error {
	schema := tenant.Resources.Schema + "_" + markedGroup
	var current *string
	if err := conn.QueryRow(ctx, `SELECT obj_description(to_regnamespace($1), 'pg_namespace')`, schema).Scan(&current); err != nil {
		return fmt.Errorf("registry: read mark of %s: %w", schema, err)
	}
	want := markPrefix + tenant.ID.String()
	if current != nil && strings.HasPrefix(*current, markPrefix) && *current != want {
		return fmt.Errorf("registry: schema %s already belongs to another tenant", schema)
	}
	if _, err := conn.Exec(ctx, "COMMENT ON SCHEMA "+pgx.Identifier{schema}.Sanitize()+" IS "+quoteLiteral(want)); err != nil {
		return fmt.Errorf("registry: mark %s: %w", schema, err)
	}
	return nil
}

func parseMark(schema, mark string) (tenancy.Tenant, bool) {
	base, ok := strings.CutSuffix(schema, "_"+markedGroup)
	if !ok || tenancy.ValidateSchema(base) != nil {
		return tenancy.Tenant{}, false
	}
	id, err := ids.Parse(strings.TrimPrefix(mark, markPrefix))
	if err != nil || id.IsNil() {
		return tenancy.Tenant{}, false
	}
	return tenancy.Tenant{ID: id, Resources: tenancy.Resources{Schema: base}}, true
}

func quoteLiteral(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}
