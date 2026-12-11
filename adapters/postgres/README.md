# PostgreSQL adapter

`schema.sql` is the durable PostgreSQL boundary for Spool. It provides:

- tenant-scoped workflow identity;
- `FOR UPDATE SKIP LOCKED` worker claims;
- lease generation fencing;
- a unique effect key for effectively-once side effects;
- transactional reserve/commit markers;
- WAL events for audit and replay;
- expired-lease recovery.

The application must run each function through a TLS-verified PostgreSQL
connection pool and keep workflow payloads in a separate encrypted store when
they contain sensitive data. `spool_commit_effect` is deliberately a single
transactional function: a caller must not perform the external side effect
after it has lost the lease. External systems that cannot participate in the
transaction require an idempotency key equal to `(tenant_id, effect_key)`.
