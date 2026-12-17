package bootstrap

import (
	"errors"
	"fmt"
	"time"

	"github.com/kumi-blocks/libs/kumi-auth/go/auth"
	"github.com/kumi-blocks/libs/kumi-license/go/license"
	"github.com/kumi-blocks/libs/kumi-ratelimit/go/ratelimit"
	"github.com/kumi-blocks/libs/kumi-store/go/postgres"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/hashira"
	tenantregistry "github.com/kumi-blocks/libs/kumi-tenancy/go/registry"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"

	"github.com/kumi-blocks/nagare/internal/webhooks/adapters/localkey"
	"github.com/kumi-blocks/nagare/internal/webhooks/adapters/vault"
)

type Config struct {
	KafkaBrokers []string `env:"KAFKA_BROKERS"`
	// KafkaGroupSuffix keeps a developer's local run out of the deployed service's consumer groups.
	KafkaGroupSuffix string   `env:"KAFKA_GROUP_SUFFIX"`
	Workers          []string `env:"NAGARE_WORKERS" envDefault:"ingest,dispatch,cleanup"`
	Database         postgres.Config
	Tenancy          tenancy.Config
	Hashira          hashira.Config
	Registry         tenantregistry.Config
	Auth             auth.Config
	RateLimit        ratelimit.Config
	License          license.Config
	// APIDocsMode is protected (token required, the SaaS default), public or off.
	APIDocsMode         string   `env:"API_DOCS_MODE" envDefault:"protected"`
	AuthRotationBrokers []string `env:"AUTH_ROTATION_BROKERS"`
	// Vault and LocalKey only read the secrets written before the key port (KEYS_*), until the rewrap moves them.
	Vault          vault.Config
	LocalKey       localkey.Config
	RewrapInterval time.Duration `env:"NAGARE_REWRAP_INTERVAL" envDefault:"10m"`
	// EgressDenyCIDRs adds ranges to the built-in private and reserved ones; EgressAllowCIDRs opens ranges for local runs.
	EgressDenyCIDRs     []string        `env:"NAGARE_EGRESS_DENY_CIDRS"`
	EgressAllowCIDRs    []string        `env:"NAGARE_EGRESS_ALLOW_CIDRS"`
	SendTimeout         time.Duration   `env:"NAGARE_SEND_TIMEOUT" envDefault:"10s"`
	DispatchInterval    time.Duration   `env:"NAGARE_DISPATCH_INTERVAL" envDefault:"1s"`
	DispatchConcurrency int             `env:"NAGARE_DISPATCH_CONCURRENCY" envDefault:"32"`
	MaxInFlight         int             `env:"NAGARE_MAX_IN_FLIGHT" envDefault:"4"`
	Lease               time.Duration   `env:"NAGARE_LEASE" envDefault:"30s"`
	RetrySchedule       []time.Duration `env:"NAGARE_RETRY_SCHEDULE"`
	RetryJitter         float64         `env:"NAGARE_RETRY_JITTER" envDefault:"0.2"`
	CircuitThreshold    int             `env:"NAGARE_CIRCUIT_THRESHOLD" envDefault:"5"`
	CircuitBaseDelay    time.Duration   `env:"NAGARE_CIRCUIT_BASE_DELAY" envDefault:"30s"`
	CircuitMaxDelay     time.Duration   `env:"NAGARE_CIRCUIT_MAX_DELAY" envDefault:"30m"`
	DeliveryMaxAge      time.Duration   `env:"NAGARE_DELIVERY_MAX_AGE" envDefault:"72h"`
	// DisableAfter is how long an endpoint fails without a success before its subscription is disabled (ADR 18).
	DisableAfter     time.Duration `env:"NAGARE_DISABLE_AFTER" envDefault:"120h"`
	Retention        time.Duration `env:"NAGARE_RETENTION" envDefault:"720h"`
	CleanupInterval  time.Duration `env:"NAGARE_CLEANUP_INTERVAL" envDefault:"10m"`
	MaxSubscriptions int           `env:"NAGARE_MAX_SUBSCRIPTIONS" envDefault:"20"`
	// TenantScanInterval is how often the dispatch looks for tenants provisioned since it started.
	TenantScanInterval time.Duration `env:"NAGARE_TENANT_SCAN_INTERVAL" envDefault:"5s"`
	// ProvisionerDatabaseURL is an admin role that creates tenant schemas, used only by the provisioner worker.
	ProvisionerDatabaseURL string `env:"NAGARE_PROVISIONER_DATABASE_URL"`
	AppRole                string `env:"DATABASE_APP_ROLE" envDefault:"nagare_app"`
}

func checkDeliveryConfig(cfg Config) error {
	var problems []error
	if cfg.RetryJitter < 0 || cfg.RetryJitter >= 1 {
		problems = append(problems, fmt.Errorf("NAGARE_RETRY_JITTER is %v, want at least 0 and below 1", cfg.RetryJitter))
	}
	for _, step := range cfg.RetrySchedule {
		if step <= 0 {
			problems = append(problems, fmt.Errorf("NAGARE_RETRY_SCHEDULE has %v, want only positive intervals", step))
			break
		}
	}
	if cfg.CircuitThreshold < 1 {
		problems = append(problems, fmt.Errorf("NAGARE_CIRCUIT_THRESHOLD is %d, want at least 1", cfg.CircuitThreshold))
	}
	if cfg.CircuitBaseDelay <= 0 || cfg.CircuitMaxDelay < cfg.CircuitBaseDelay {
		problems = append(problems, fmt.Errorf("NAGARE_CIRCUIT_BASE_DELAY %v and NAGARE_CIRCUIT_MAX_DELAY %v, want 0 < base <= max",
			cfg.CircuitBaseDelay, cfg.CircuitMaxDelay))
	}
	if cfg.DeliveryMaxAge <= 0 {
		problems = append(problems, fmt.Errorf("NAGARE_DELIVERY_MAX_AGE is %v, want a positive duration", cfg.DeliveryMaxAge))
	}
	if cfg.MaxInFlight < 1 || cfg.DispatchConcurrency < 1 {
		problems = append(problems, fmt.Errorf("NAGARE_MAX_IN_FLIGHT %d and NAGARE_DISPATCH_CONCURRENCY %d, want at least 1",
			cfg.MaxInFlight, cfg.DispatchConcurrency))
	}
	if cfg.DisableAfter < 0 {
		problems = append(problems, fmt.Errorf("NAGARE_DISABLE_AFTER is %v, want a positive duration", cfg.DisableAfter))
	}
	if cfg.SendTimeout <= 0 || cfg.Lease <= cfg.SendTimeout {
		problems = append(problems, fmt.Errorf("NAGARE_LEASE %v must be longer than NAGARE_SEND_TIMEOUT %v, or a delivery is sent twice at once",
			cfg.Lease, cfg.SendTimeout))
	}
	return errors.Join(problems...)
}
