# Spool qualification contract

Qualification is evidence, not a declaration in source code. A green source
or unit job does not imply that a 72-hour run, PostgreSQL deployment, or a
memory target has already been measured.

## Gates

1. Source and unit checks compile `src/spool.noqeri` and run
   `tests/spool_test.noqeri` with the Noqeri compiler from
   `EMN90909/Noqeri`.
2. The capacity job schedules 100,000 records and executes the 1,000-workflow
   bounded-concurrency model. It records peak RSS as an artifact and fails if
   the scale-process upper bound reaches 256 MB. The framework resource budget
   separately rejects memory, CPU and I/O admissions beyond configured limits.
3. Recovery tests append committed records, replay them, and fail if a
   committed sequence disappears or an already-committed effect is accepted a
   second time.
4. Tenant tests exercise cross-tenant schedule, execute, cancel, usage, HTTP,
   MCP and PostgreSQL denials.
5. PostgreSQL qualification starts an isolated PostgreSQL service in CI,
   applies `adapters/postgres/schema.sql`, and runs
   `tests/postgres_smoke.sql`. Production deployments must additionally use
   TLS verification and a bounded connection pool.
6. MCP tests run the stdio and Streamable HTTP contract against a reference
   client. Protocol compatibility is not inferred from a type-check alone.
7. The 72-hour job is manual/scheduled and intentionally separate from the
   fast PR gate. Its result must be retained as an Actions artifact.
8. The C11 WAL adapter is compiled with strict warnings and AddressSanitizer /
   UndefinedBehaviorSanitizer. It must replay committed markers, fence stale
   leases, reject duplicate effects and truncate an incomplete tail.

The pure-Noqeri layer expresses the policy and state transitions. Noqeri's
native runtime supplies the actual sockets, TLS, PostgreSQL and atomic host
boundaries. A deployment must provide those adapters before it can claim the
external gates.
