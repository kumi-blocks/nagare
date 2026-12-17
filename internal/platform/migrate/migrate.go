package migrate

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"
	"github.com/pressly/goose/v3"
	"github.com/pressly/goose/v3/lock"

	"github.com/kumi-blocks/nagare/internal/platform/registry"
)

const (
	VersionTable     = "goose_db_version"
	maxBaseSchemaLen = 55
)

var Groups = []string{"nagare"}

type Options struct {
	DatabaseURL string
	AppRole     string
	Source      fs.FS
	BaseSchemas []string
	// IncludeProvisioned adds every base the provisioner marked in the database (tenants created by Hashira), so
	// that a deploy brings them to the latest version too.
	IncludeProvisioned bool
}

type Migrator struct {
	logger *slog.Logger
	opts   Options
	config *pgx.ConnConfig
}

type MigrationStatus struct {
	Schema    string
	Version   int64
	Name      string
	Applied   bool
	AppliedAt time.Time
}

func New(logger *slog.Logger, opts Options) (*Migrator, error) {
	if len(opts.BaseSchemas) == 0 && !opts.IncludeProvisioned {
		return nil, errors.New("no tenant schema to migrate")
	}
	if err := validateBaseSchemas(opts.BaseSchemas); err != nil {
		return nil, err
	}
	if opts.Source == nil {
		return nil, errors.New("migrations source is required")
	}
	config, err := pgx.ParseConfig(opts.DatabaseURL)
	if err != nil {
		return nil, fmt.Errorf("parse database url: %w", err)
	}
	return &Migrator{logger: logger, opts: opts, config: config}, nil
}

// ListBaseSchemas returns the bases of the static tenants. With TENANCY_SOURCE=hashira and no static tenant the
// list is empty: the provisioned tenants come from the database (IncludeProvisioned).
func ListBaseSchemas(cfg tenancy.Config) ([]string, error) {
	if cfg.Source == tenancy.SourceHashira && cfg.Tenants == "" && cfg.TenantsFile == "" {
		return nil, nil
	}
	resolver, err := tenancy.NewStaticResolver(cfg)
	if err != nil {
		return nil, err
	}
	tenants := resolver.ListTenants()
	schemas := make([]string, 0, len(tenants))
	for _, t := range tenants {
		schemas = append(schemas, t.Resources.Schema)
	}
	slices.Sort(schemas)
	return schemas, nil
}

func BuildSchemaName(base, group string) string {
	return base + "_" + group
}

func (m *Migrator) Up(ctx context.Context) error {
	admin, err := pgx.ConnectConfig(ctx, m.config.Copy())
	if err != nil {
		return fmt.Errorf("connect database: %w", err)
	}
	defer func() { _ = admin.Close(ctx) }()
	if err = checkAppRole(ctx, admin, m.opts.AppRole); err != nil {
		return err
	}
	bases, err := m.listBases(ctx, admin)
	if err != nil {
		return err
	}
	for _, base := range bases {
		for _, group := range Groups {
			schema := BuildSchemaName(base, group)
			if _, err := admin.Exec(ctx, "CREATE SCHEMA IF NOT EXISTS "+pgx.Identifier{schema}.Sanitize()); err != nil {
				return fmt.Errorf("create schema %s: %w", schema, err)
			}
			if err := m.upSchema(ctx, schema, group); err != nil {
				return fmt.Errorf("migrate schema %s: %w", schema, err)
			}
			if err := grantAccess(ctx, admin, schema, m.opts.AppRole); err != nil {
				return fmt.Errorf("grant %s on schema %s: %w", m.opts.AppRole, schema, err)
			}
		}
	}
	return nil
}

// listBases returns the configured bases plus, with IncludeProvisioned, the bases the provisioner marked, sorted
// and without duplicates.
func (m *Migrator) listBases(ctx context.Context, conn *pgx.Conn) ([]string, error) {
	bases := slices.Clone(m.opts.BaseSchemas)
	if m.opts.IncludeProvisioned {
		marked, err := registry.ReadMarks(ctx, conn)
		if err != nil {
			return nil, err
		}
		for _, tenant := range marked {
			bases = append(bases, tenant.Resources.Schema)
		}
	}
	slices.Sort(bases)
	bases = slices.Compact(bases)
	if err := validateBaseSchemas(bases); err != nil {
		return nil, err
	}
	if m.opts.IncludeProvisioned {
		if err := m.warnUnmarked(ctx, conn, bases); err != nil {
			return nil, err
		}
	}
	return bases, nil
}

// warnUnmarked reports the bases that hold Nagare migrations but are neither listed nor marked: a provisioning that
// failed before the mark leaves one, and no deploy upgrades it until Hashira provisions the tenant again.
func (m *Migrator) warnUnmarked(ctx context.Context, conn *pgx.Conn, bases []string) error {
	rows, err := conn.Query(ctx, `
		SELECT left(n.nspname, length(n.nspname) - length('_nagare'))
		FROM pg_namespace n
		WHERE n.nspname LIKE '%\_nagare'
		  AND coalesce(obj_description(n.oid, 'pg_namespace'), '') NOT LIKE 'kumi.tenant\_id=%'
		  AND EXISTS (SELECT 1 FROM pg_tables t WHERE t.schemaname = n.nspname AND t.tablename = $1)
		ORDER BY 1`, VersionTable)
	if err != nil {
		return fmt.Errorf("list unmarked schemas: %w", err)
	}
	found, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return fmt.Errorf("list unmarked schemas: %w", err)
	}
	for _, base := range found {
		if _, listed := slices.BinarySearch(bases, base); !listed {
			m.logger.WarnContext(ctx, "tenant schema is not marked, so it is not migrated", "db_schema", base+"_nagare")
		}
	}
	return nil
}

func (m *Migrator) upSchema(ctx context.Context, schema, group string) error {
	provider, db, err := m.openProvider(schema, group)
	if err != nil {
		return err
	}
	defer func() { _ = db.Close() }()
	results, err := provider.Up(ctx)
	for _, result := range results {
		if result.Error != nil {
			continue
		}
		m.logger.InfoContext(ctx, "migration applied",
			"db_schema", schema, "version", result.Source.Version, "duration_ms", result.Duration.Milliseconds())
	}
	if err != nil {
		return err
	}
	version, err := provider.GetDBVersion(ctx)
	if err != nil {
		return err
	}
	m.logger.InfoContext(ctx, "schema migrated", "db_schema", schema, "version", version, "applied", len(results))
	return nil
}

func (m *Migrator) Status(ctx context.Context) ([]MigrationStatus, error) {
	conn, err := pgx.ConnectConfig(ctx, m.config.Copy())
	if err != nil {
		return nil, fmt.Errorf("connect database: %w", err)
	}
	defer func() { _ = conn.Close(ctx) }()
	bases, err := m.listBases(ctx, conn)
	if err != nil {
		return nil, err
	}
	var statuses []MigrationStatus
	for _, base := range bases {
		for _, group := range Groups {
			schema := BuildSchemaName(base, group)
			found, err := m.readSchemaStatus(ctx, schema, group)
			if err != nil {
				return nil, fmt.Errorf("status of schema %s: %w", schema, err)
			}
			statuses = append(statuses, found...)
		}
	}
	return statuses, nil
}

func (m *Migrator) readSchemaStatus(ctx context.Context, schema, group string) ([]MigrationStatus, error) {
	provider, db, err := m.openProvider(schema, group)
	if err != nil {
		return nil, err
	}
	defer func() { _ = db.Close() }()
	var initialized bool
	err = db.QueryRowContext(ctx,
		"SELECT EXISTS (SELECT 1 FROM pg_tables WHERE schemaname = $1 AND tablename = $2)",
		schema, VersionTable).Scan(&initialized)
	if err != nil {
		return nil, err
	}
	if !initialized {
		sources := provider.ListSources()
		statuses := make([]MigrationStatus, 0, len(sources))
		for _, source := range sources {
			statuses = append(statuses, MigrationStatus{Schema: schema, Version: source.Version, Name: source.Path})
		}
		return statuses, nil
	}
	found, err := provider.Status(ctx)
	if err != nil {
		return nil, err
	}
	statuses := make([]MigrationStatus, 0, len(found))
	for _, s := range found {
		statuses = append(statuses, MigrationStatus{
			Schema:    schema,
			Version:   s.Source.Version,
			Name:      s.Source.Path,
			Applied:   s.State == goose.StateApplied,
			AppliedAt: s.AppliedAt,
		})
	}
	return statuses, nil
}

func (m *Migrator) openProvider(schema, group string) (*goose.Provider, *sql.DB, error) {
	source, err := fs.Sub(m.opts.Source, group)
	if err != nil {
		return nil, nil, fmt.Errorf("open migrations %s: %w", group, err)
	}
	config := m.config.Copy()
	config.RuntimeParams["search_path"] = schema
	locker, err := lock.NewPostgresSessionLocker()
	if err != nil {
		return nil, nil, fmt.Errorf("create migration lock: %w", err)
	}
	db := stdlib.OpenDB(*config)
	provider, err := goose.NewProvider(goose.DialectPostgres, db, source,
		goose.WithTableName(schema+"."+VersionTable),
		goose.WithDisableGlobalRegistry(true),
		goose.WithSessionLocker(locker),
	)
	if err != nil {
		_ = db.Close()
		return nil, nil, fmt.Errorf("load migrations %s: %w", group, err)
	}
	return provider, db, nil
}

func validateBaseSchemas(schemas []string) error {
	for _, schema := range schemas {
		if err := tenancy.ValidateSchema(schema); err != nil {
			return err
		}
		if len(schema) > maxBaseSchemaLen {
			return fmt.Errorf("schema %q is longer than %d characters", schema, maxBaseSchemaLen)
		}
	}
	return nil
}
