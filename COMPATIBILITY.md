# Spool maturity and C-runtime comparison

Spool is a workflow policy and durability framework, not a replacement for
every operating-system primitive. Mature C libraries establish useful
boundaries that Spool follows through its host adapter ABI.

| Concern | Mature C-library pattern | Spool contract | Current status |
| --- | --- | --- | --- |
| Event loop | libuv uses non-blocking OS polling and keeps loop ownership explicit; its loop is not generally thread-safe | Rill owns the reactor; Spool owns deadlines, cancellation and admission | Policy implemented; native Rill binding required |
| Buffered I/O | libevent provides buffered events, callbacks, watermarks, timeouts and rate-limit groups | `HttpBinding`, bounded request/result sizes, deadlines and token buckets | Policy implemented; Scurry/Tern transport required |
| Durability | SQLite WAL/journal separates commit visibility from storage and defines sync/durability choices | Commit sequence, replay, effect reservation and host `append_commit` callback | State model implemented; durable adapter required |
| Concurrency | Mature runtimes separate loop-thread work from worker-pool work and make backpressure explicit | `WorkerPool`, `TaskTracker`, bounded queue, three-phase shutdown | Implemented as pure policy model |
| Security | Host libraries leave credential/TLS policy at explicit boundaries | Tenant policy, scopes, request limits, TLS-required adapter fields | Policy implemented; credential/TLS provider required |
| Observability | OpenTelemetry correlates metrics and traces with propagated context | `SpoolMetrics` and tenant-bound `SpoolTraceContext` | Local counters implemented; exporter required |

## What “mature” means here

The pure-Noqeri layer is mature when it has deterministic state transitions,
overflow-safe admission, stale-worker fencing, bounded resource usage,
explicit shutdown, and a stable ABI for storage/network/event-loop providers.
It is not mature to claim PostgreSQL durability, TLS security, or 72-hour
availability until those adapters have been run in qualification jobs.

The C ABI in `include/spool/spool_abi.h` is intentionally small. It lets a
SQLite/WAL, PostgreSQL, or custom journal provider implement persistence without
embedding C-library assumptions into the workflow state machine. The adapter
must provide a clock, commit append, effect reservation/release, and audit
events; every callback is tenant/workflow keyed.

## Adapter requirements before production claims

1. Use a monotonic clock for leases and request deadlines.
2. Make `append_commit` durable before acknowledging a committed effect.
3. Enforce effect reservation and release atomically with the workflow key.
4. Verify TLS certificates for PostgreSQL and remote HTTP providers.
5. Keep each tenant's sessions, jobs, audit events, metrics and replay records
   isolated.
6. Run crash/replay, duplicate-effect, cancellation, rate-limit, sanitizer,
   and long-run tests on the adapter—not only on the pure policy model.
