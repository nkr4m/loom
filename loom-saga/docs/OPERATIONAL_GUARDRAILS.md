# `loom-saga` Operational Guardrails & Caller-Owned Trade-Offs

## 1. Scope & Current Guarantees
`loom-saga` provides PostgreSQL-backed saga node persistence and lease-based fencing (`locked_by` + `lease_expires_at` CAS transitions) for Java 21 / Spring Boot 3.4 applications sharing the `loom-parent` reactor (`loom-common`, `loom-saga`, `loom-demo`, `loom-outbox`).

What the library **guarantees** today:
* **Single-winner lease claims & theft:** Atomic CAS predicates on `saga_nodes` prevent two workers from stealing the same expired `RUNNING` or `COMPENSATING` lease at once.
* **Heartbeat & completion fencing:** `renewLeases`, `completeNode`, and fenced state transitions verify `locked_by = :workerId` so a stalled worker (e.g., after a GC pause) cannot extend a stolen lease or commit a stale transition.
* **Schema & index baseline:** Managed via Liquibase under `loom-saga/src/main/resources/db/changelog/db.changelog-master.xml` with `spring.jpa.hibernate.ddl-auto=validate` on the saga datasource.
* **Live DB verification:** `SagaLeaseFencingLocalIntegrationTest` validates the fencing predicates against PostgreSQL (`localhost:5432/loom_db`) using per-test `rootPathKey` isolation.

What the library **intentionally does not** include yet:
* Monotonic epoch/fencing tokens (`fencing_token`) alongside `locked_by`.
* Built-in transactional outbox relay or cross-service exactly-once delivery.
* Automatic dead-letter quarantine or operator replay queues.

---

## 2. Caller-Owned Responsibilities (Known Trade-Offs)

### Idempotent Step Handlers
DB leases fence **state rows**, not external side effects. If `worker-A` times out or loses its lease after calling a downstream API (payment capture, inventory reservation, email dispatch) and `worker-B` steals the lease, the step can execute again.
* **Requirement:** Derive idempotency keys deterministically from workflow/node/attempt identity (never random UUIDs per retry) inside your step adapter or downstream service.
* **Check:** Verify that re-running any `RESERVE_*` or `CHARGE_*` handler with the same input produces no duplicate financial or state mutation.

### Poison-Pill & Max-Retry Handling
`loom-saga` tracks `max_retries` and failure policies (`ABORT_WORKFLOW`, `IGNORE_AND_PROCEED`), but does not ship a persistent DLQ table or automated quarantine workflow.
* **Requirement:** Classify non-retriable errors (bad payload, schema mismatch, auth failure) explicitly in your handler so they fail fast instead of burning lease TTLs.
* **Alerting:** Monitor nodes repeatedly hitting `FAILED` or getting re-claimed by `SagaRecoverySweeper` and route them to an application-level incident/replay log.

### External Side-Effect & Dual-Write Boundaries
Because saga transitions and outbox publishing are kept separate for now, callers owning `loom-outbox` or Kafka/HTTP producers must handle partial-failure semantics at the application boundary.
* **Requirement:** Keep `SagaNodeStore` `REQUIRES_NEW` audit/state writes strictly gated on fenced CAS success (`updatedRows == 1`), and make downstream consumers tolerant of at-least-once replays.

---

## 3. Lease, Heartbeat & Recovery Sizing

| Parameter | Current Local Baseline | Production Guidance |
| :--- | :--- | :--- |
| `loom.lease.duration-seconds` | `30` | Set `>= 3x` p99 step + DB round-trip budget; avoid ultra-short TTLs under GC churn. |
| `loom.lease.heartbeat-interval-seconds` | `10` | Keep `<= lease.duration-seconds / 3` so transient hiccups don't trigger premature theft. |
| `loom.recovery.enabled` | `true` (local) | Enable on dedicated sweeper/worker capacity; consider disabling on read/API-only replicas. |
| `loom.recovery.poll-interval-ms` | `3000` (local override) / `15000` | Use jittered/staggered intervals across pods to avoid synchronized `stealExpiredLease` bursts. |
| `loom.recovery.batch-size` | `50` | Cap per-tick recovery work to protect HikariCP (`maximum-pool-size=10` in local config) from starvation. |
| `spring.jpa.hibernate.ddl-auto` | `validate` | Keep `validate` on saga tables; apply DDL only via Liquibase changesets. |

---

## 4. Multi-Instance & Rollout Checklist
* **Unique worker IDs:** Ensure `locked_by` values are unique per running worker instance (and avoid reusing stale identifiers across fast restarts without accounting for in-flight requests).
* **No broad test/fixture cleanup in shared DBs:** Keep integration test cleanup strictly scoped to test `rootPathKey` prefixes; never run `deleteAll()` against shared environments.
* **Startup fixtures off by default:** Keep `loom.demo.recovery-test=false` outside dedicated crash-recovery verification runs.
* **Index health:** Confirm `idx_saga_nodes_active_lease_expiry` (`state, lease_expires_at` partial index on active states) and `idx_saga_nodes_locked_by` remain intact after Liquibase updates.