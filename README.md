# Spool

Spool is Noqeri's durable automation and time-dependent workflow framework.
It is pure Noqeri at the framework layer. No C++, Node.js, hidden daemon, or
process-local callback is required to describe a workflow.

Spool provides explicit building blocks for:

- scheduled and persisted workflow state;
- asynchronous event-loop integration through Noqeri's event, future, clock,
  async-socket, HTTP and worker primitives;
- retries, timeouts, cancellation, leases and crash recovery;
- idempotency/effect reservation so duplicate side effects are rejected where
  the integration can provide a durable commit boundary;
- tenant permissions and resource usage metering;
- PostgreSQL/TLS/pooling and MCP transport bindings.

The low-level host adapters remain in the Noqeri repository. Spool owns the
workflow policy and state machine so automation is a supported Noqeri library,
not an internal compiler feature.

Production policy primitives now include overflow-safe request/result limits,
per-tenant token-bucket admission, metrics counters, tenant-bound trace
context, and strict lease-fencing helpers for workers that may outlive a
lease. `include/spool/spool_abi.h` defines the small C ABI required by a
SQLite/WAL, PostgreSQL, Rill, or Scurry/Tern adapter.

The repository also ships a portable C11 append-only WAL adapter in
`src/spool_wal.c`. It fsyncs reserve, commit and release records, truncates a
torn tail during replay, preserves committed effect markers across restart and
rejects stale lease generations and duplicate commits. The PostgreSQL contract
in `adapters/postgres/schema.sql` mirrors those invariants with row locks,
`SKIP LOCKED` claims, unique effect keys and transactional commit functions.

## Status

The repository contains a pure-Noqeri API, explicit admission controls and a
qualification harness. The engine-level resource budget tracks memory bytes,
CPU milliseconds and I/O operations, rejects over-budget work, and exposes
the same counters for native atomic or transactional adapters.
The GitHub Actions workflow is the authority for measured qualification. The
memory, 72-hour, PostgreSQL and external MCP gates are not claimed as passed
until their corresponding workflow jobs produce artifacts. The scale harness
exercises 100,000 scheduler entries and 1,000 worker slots; its storage is a
deterministic in-process qualification model until a durable PostgreSQL or
file-backed adapter is configured.

## Targets

| Gate | Target | Implementation/measurement |
| --- | ---: | --- |
| Idle engine RSS | < 15 MB | CI RSS probe |
| Persisted schedules | >= 100,000 | durable-index benchmark |
| Concurrent I/O workflows | 1,000 | bounded worker benchmark |
| Engine RSS at target concurrency | < 256 MB | CI scale-process RSS gate |
| Sustained execution | 72 hours | manual `workflow_dispatch` long-run gate |
| Crash recovery | zero lost committed jobs | commit/replay test |
| Duplicate side effects | rejected where supported | effect-key state machine test |
| Tenant isolation | all policy tests | negative authorization tests |
| Usage metering | atomic/accurate adapter contract | ledger invariant tests |
| PostgreSQL | TLS + pooling | container-backed transactional smoke job; deployment TLS remains host configuration |
| WAL recovery | no lost committed marker after torn tail | C11 adapter + sanitizer job |
| MCP | interoperability | protocol contract job |

The in-process resource budget is a policy guard, not a substitute for an OS
RSS measurement. CI therefore fails the scale-process upper bound at 256 MB,
while the idle <15 MB target remains pending a standalone native engine probe.

See [COMPATIBILITY.md](COMPATIBILITY.md) for the comparison with libuv,
libevent, SQLite WAL and OpenTelemetry-style host boundaries.

## License

Spool is available under either the MIT License or Apache License 2.0. See
`LICENSE-MIT` and `LICENSE-APACHE`.
