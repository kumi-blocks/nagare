# Commands

- Build: `make build` (`bin/platform-nagare`). `make build-dev` adds `-tags kumi_dev`, the only build that trusts dev license keys.
- Unit tests: `make test`. One test: `go test ./internal/webhooks/... -run TestName -count=1`.
- Integration: `make test-integration` (Testcontainers with Postgres, Redpanda and Vault; needs Docker; `-tags integration`).
- Lint: `make lint` runs gofmt, `go vet`, golangci-lint, `migrate-lint` (Squawk) and `api-lint` (vacuum).
- Contract: `make openapi` rewrites `api/openapi/nagare.v1.yaml` from the code. Commit the diff.
- Run locally: `make run` with `KUMI_DEV_HOST`, `NAGARE_VAULT_TOKEN` and `KUMI_LICENSE_DIR` set.

# Conventions

- The contract is code-first (huma) in `internal/webhooks/httpapi`. Never hand edit `api/openapi/nagare.v1.yaml`. `TestCommittedSpecIsWhatTheCodeServes` fails when it drifts.
- Errors come from `kumi-core/errs` plus `NAGARE-*` in `internal/errcodes`, declared per route with `kumi-openapi/apierr`. A route that answers an undeclared code fails the integration tests.
- A new scope goes in `internal/webhooks/httpapi/scopes.go`. `TestScopeBlockDeclaresExactlyTheScopesTheRoutesRequire` rejects a scope without a route and a route without a declared scope.
- Every subscription change writes a `nagare.audit.recorded.v1` fact to the outbox in the same transaction. Never put the signing secret or the full endpoint URL in `details`.
- The `whsec_` secret is shown only on create and rotate, and is stored encrypted through `kumi-keys`.
- The endpoint URL passes the egress policy on create, on update and in the `Dialer` of every send (`internal/webhooks/adapters/egress`).
- Commit subjects start with `nagare: `.

# Migrations

- goose SQL in `migrations/nagare`, embedded in the binary. Expand and contract only, no `Down`. A `squawk-ignore` needs a `-- reason:` line right above it.
- Every table with `tenant_id` has `FORCE ROW LEVEL SECURITY` and the `NULLIF(current_setting('kumi.tenant_id', true), '')::uuid` policy.

# Gotchas

- `go.mod` requires the libs by published version, with no `replace`. Bump them with tools `scripts/release/libs-bump.sh <version>`; try an unreleased libs change from a `go.work` outside the repos. CI uses `GOWORK=off`.
- `make lint` includes `mk/api.mk` from `../../tools/kumi-apitools` or clones it into `~/.cache/kumi`. The first run needs network.
- The `dispatch`, `cleanup` and `relay` workers need `NAGARE_JOBS_DATABASE_URL`, a role different from `DATABASE_URL`. `migrate` refuses superuser, `BYPASSRLS` or table-owner roles.
- Nagare never creates Kafka topics. `nagare.audit.v1` comes from the environment provisioning.
- `TENANCY_FEED` is required. With `KUMI_ENV=local`, `make run` reads `config/tenants.json` through `KUMI_CONFIG_DIR`.
- The process does not start without a license for `nagare`. Use `make build-dev` locally.

# Boundaries

- Nagare delivers events that products publish. It does not own business events, sign people in (Kagi) or keep the audit trail (Kiroku).
- Tenants and contracted products come only from the Kanri registry through `kumi-tenancy`.
