# Domain rules of Nagare

What the service does and must keep doing. The ADRs of `kumi-blocks/architecture` say why. Update this file in the
same commit that changes the behavior.

- Every subscription change writes a `nagare.audit.recorded.v1` fact to the outbox in the same transaction. Never put the signing secret or the full endpoint URL in `details`.
- The `whsec_` secret is shown only on create and rotate, and is stored encrypted through `kumi-keys`.
- The endpoint URL passes the egress policy on create, on update and in the `Dialer` of every send (`internal/webhooks/adapters/egress`).
- Nagare is an extension the tenant turns on and off (ADR 41). The ingest decides in `extensionSwitches.admitEvent`, by the headers and before any transaction. A new per-tenant loop goes in `tenantLoopSet`: `add` runs it hourly while Nagare is off, `active` alone stops it.
- The ingest waits for a database that is down and never sends an event to the dead letter topic for it: `consumer.PatientDeduper` with `inbox.IsPassing` in `newIngestConsumer`. Any other error is tried 5 times.
- In doubt (unknown tenant, stale registry) accept the event and do not end deliveries: `Admits`. The loops follow the last known state: `IsExtensionOn`.
- Nagare delivers events that products publish. It does not own business events, sign people in (Kagi) or keep the audit trail (Kiroku).
- Tenants, contracted products and extensions come only from the Kanri registry through `kumi-tenancy`.
