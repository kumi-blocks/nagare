package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"text/tabwriter"

	"github.com/kumi-blocks/libs/kumi-license/go/license"
	"github.com/kumi-blocks/libs/kumi-runtime/go/config"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"

	"github.com/kumi-blocks/nagare/internal/platform/bootstrap"
	"github.com/kumi-blocks/nagare/internal/platform/migrate"
	"github.com/kumi-blocks/nagare/internal/webhooks/httpapi"
	"github.com/kumi-blocks/nagare/migrations"
)

const migrateUsage = "usage: platform-nagare migrate <up|status>"

var version = "dev"

type migrateConfig struct {
	DatabaseURL          string `env:"DATABASE_URL,notEmpty"`
	MigrationDatabaseURL string `env:"DATABASE_MIGRATION_URL"`
	CreateDatabase       bool   `env:"DATABASE_CREATE_IF_MISSING"`
	AppRole              string `env:"DATABASE_APP_ROLE"`
	Tenancy              tenancy.Config
	License              license.Config
}

func (c migrateConfig) resolveURL() string {
	if c.MigrationDatabaseURL != "" {
		return c.MigrationDatabaseURL
	}
	return c.DatabaseURL
}

func main() {
	if err := run(context.Background(), os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	if len(args) > 0 {
		switch args[0] {
		case "healthcheck":
			return bootstrap.CheckHealth(ctx)
		case "migrate":
			return runMigrate(ctx, args[1:], os.Stdout)
		case "openapi":
			return writeSpec(os.Stdout)
		}
	}
	return bootstrap.Run(ctx, version)
}

func runMigrate(ctx context.Context, args []string, out io.Writer) error {
	if len(args) != 1 || (args[0] != "up" && args[0] != "status") {
		return errors.New(migrateUsage)
	}
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	cfg, err := config.Load[migrateConfig]()
	if err != nil {
		return fmt.Errorf("parse migrate config: %w", err)
	}
	bases, err := migrate.ListBaseSchemas(cfg.Tenancy)
	if err != nil {
		return err
	}
	logger := slog.New(slog.NewJSONHandler(out, nil))
	if args[0] == "up" {
		if err = bootstrap.RequireUpgradeLicense(ctx, cfg.License, nil, logger); err != nil {
			return fmt.Errorf("migrate up refused: %w", err)
		}
	}
	if err = ensureDatabase(ctx, cfg, logger); err != nil {
		return err
	}
	migrator, err := migrate.New(logger, migrate.Options{
		DatabaseURL:        cfg.resolveURL(),
		AppRole:            cfg.AppRole,
		Source:             migrations.FS,
		BaseSchemas:        bases,
		IncludeProvisioned: true,
	})
	if err != nil {
		return err
	}
	if args[0] == "up" {
		return migrator.Up(ctx)
	}
	statuses, err := migrator.Status(ctx)
	if err != nil {
		return err
	}
	return writeStatus(out, statuses)
}

// writeSpec prints the OpenAPI document the code serves; the publish workflow and the drift gate read it.
func writeSpec(out io.Writer) error {
	spec, err := httpapi.ExportSpec()
	if err != nil {
		return err
	}
	_, err = out.Write(spec)
	return err
}

func ensureDatabase(ctx context.Context, cfg migrateConfig, logger *slog.Logger) error {
	if !cfg.CreateDatabase {
		return nil
	}
	created, err := migrate.EnsureDatabase(ctx, cfg.resolveURL())
	if created {
		logger.InfoContext(ctx, "database created")
	}
	return err
}

func writeStatus(out io.Writer, statuses []migrate.MigrationStatus) error {
	w := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	fmt.Fprintln(w, "SCHEMA\tVERSION\tMIGRATION\tSTATE\tAPPLIED AT")
	for _, s := range statuses {
		state, appliedAt := "pending", "-"
		if s.Applied {
			state, appliedAt = "applied", s.AppliedAt.UTC().Format("2006-01-02T15:04:05Z")
		}
		fmt.Fprintf(w, "%s\t%d\t%s\t%s\t%s\n", s.Schema, s.Version, s.Name, state, appliedAt)
	}
	return w.Flush()
}
