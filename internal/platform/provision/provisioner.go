// Package provision prepares a new tenant in Nagare when Hashira asks (ADR-0012): the same migrations as
// `platform-nagare migrate up` and the registry mark that the dispatch and cleanup workers read.
package provision

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5"
	"github.com/kumi-labs/kumi-tenancy/go/provisioning"
	"github.com/kumi-labs/kumi-tenancy/go/tenancy"
	tenantsrest "github.com/kumi-labs/platform-hashira/api/gen/go/tenants/v1/rest"

	"github.com/kumi-labs/platform-nagare/internal/platform/migrate"
	"github.com/kumi-labs/platform-nagare/internal/platform/registry"
	"github.com/kumi-labs/platform-nagare/migrations"
)

var _ provisioning.Provisioner = (*Provisioner)(nil)

type Options struct {
	DatabaseURL string
	AppRole     string
}

type Provisioner struct {
	logger *slog.Logger
	opts   Options
	config *pgx.ConnConfig
}

func New(logger *slog.Logger, opts Options) (*Provisioner, error) {
	config, err := pgx.ParseConfig(opts.DatabaseURL)
	if err != nil {
		return nil, fmt.Errorf("provision: parse database url: %w", err)
	}
	return &Provisioner{logger: logger, opts: opts, config: config}, nil
}

func (p *Provisioner) Provision(ctx context.Context, tenant tenancy.Tenant, _ tenantsrest.BlockPlacement) ([]provisioning.Step, error) {
	migrator, err := migrate.New(p.logger, migrate.Options{
		DatabaseURL: p.opts.DatabaseURL,
		AppRole:     p.opts.AppRole,
		Source:      migrations.FS,
		BaseSchemas: []string{tenant.Resources.Schema},
	})
	if err != nil {
		return nil, &provisioning.StepError{Step: provisioning.StepSchema, Err: err}
	}
	conn, err := pgx.ConnectConfig(ctx, p.config.Copy())
	if err != nil {
		return nil, &provisioning.StepError{Step: provisioning.StepSchema, Err: fmt.Errorf("connect database: %w", err)}
	}
	defer func() { _ = conn.Close(ctx) }()
	if err := checkOwner(ctx, conn, tenant); err != nil {
		return nil, &provisioning.StepError{Step: provisioning.StepSchema, Err: err}
	}
	if err := migrator.Up(ctx); err != nil {
		return nil, &provisioning.StepError{Step: provisioning.StepMigrations, Err: err}
	}
	done := make([]provisioning.Step, 0, 4)
	done = append(done, provisioning.StepSchema, provisioning.StepMigrations, provisioning.StepRLS)
	if err := registry.Mark(ctx, conn, tenant); err != nil {
		return done, &provisioning.StepError{Step: provisioning.StepMigrations, Err: err}
	}
	return append(done, provisioning.StepTopics), nil
}

// UpgradeProvisioned brings every tenant marked in the database to the latest migration when the worker starts,
// so a tenant provisioned by the previous version during a deploy is not left behind.
func (p *Provisioner) UpgradeProvisioned(ctx context.Context) error {
	migrator, err := migrate.New(p.logger, migrate.Options{
		DatabaseURL:        p.opts.DatabaseURL,
		AppRole:            p.opts.AppRole,
		Source:             migrations.FS,
		IncludeProvisioned: true,
	})
	if err != nil {
		return err
	}
	return migrator.Up(ctx)
}

func checkOwner(ctx context.Context, conn *pgx.Conn, tenant tenancy.Tenant) error {
	marks, err := registry.ReadMarks(ctx, conn)
	if err != nil {
		return err
	}
	for _, marked := range marks {
		if marked.Resources.Schema == tenant.Resources.Schema && marked.ID != tenant.ID {
			return fmt.Errorf("schema %s already belongs to another tenant", tenant.Resources.Schema)
		}
	}
	return nil
}
