# Timers and Dispatch

**Incrementally locally accepted, uncommitted and not deployed (ADR-306):** dispatch projections share 5s TTL/single-flight; this is not strict mutation authority or synchronous deployment visibility. Workflow prefers the instance's pinned target before legacy active-definition lookup. Timer indexes cover `(kind, occurrence)` and `(due_ms, token)`; post-commit fresh `syncIndex` remains for pre-Put crash safety, and its removal was reverted. Strict mutation and owner read-fence changes are locally verified. The six confirmed epoch/lineage defects remain release gates. See [current timer contract](../timers-and-dispatch.md).

## Scheduling correctness update (2026-10-15)

The current contract is described in [the Chinese source](../timers-and-dispatch.md). Cron persists `{slot,cron}` identities and constructs `noRetry()` in the tenant isolate. Workflow mutations atomically enqueue `workflow-run` outbox timers, while wait/sleep park transitions release the run lease atomically. DO `setAlarm()` pre-publishes a durable generation-bearing timer through a per-object capability before writing object state; active/pending delivery state prevents stale execution and preserves retries/rearms. The bucket `wake/` index is advisory scope discovery; SQLite remains authoritative and timer cells need not be pinned. DO retry timing/caps are not identical to Cloudflare native alarms.

## Unified Timer Abstraction

All timed events are unified as:

```
timer = { dueAt, kind, scope, token }
kind ∈ { do-alarm, cron, queue-delay, queue-retry, workflow-sleep, workflow-timeout }
```

- **Storage**: due records reside in the **SQLite of their respective owning cell** (time index/time bucket); **no bucket timer index is created**;
- **Deduplication**: `token = hash(scope, kind, dueAt, occurrence)`; the cell SQLite records `fired:<token>` (TTL); **already-fired entries are skipped** (ADR-033).

## Triggering: Two Layers

| Layer | Who | Coverage | bucket |
|---|---|---|---|
| **Local due** | Each `cell-agent` maintains a local earliest-due structure for the timer cells it owns | Entries whose owner is alive | 0 |
| **Single fleet waker** | One leader elected by the bucket lease | Entries whose owner is dead/unreachable | Checks the owner record at takeover time |

- **Dispatch addressing**: send to the **logical service name** of `user-runtime` (mesh), any healthy replica; **no node table is required**;
- **Prerequisite**: the cell containing timers to be triggered must be **resident/pinned**.

## Semantics by Type

| kind | Semantics | Deduplication |
|---|---|---|
| **cron** | Minute-aligned, **best-effort**, **no backfill** | Single execution by unique key per slot |
| **queue-delay / retry** | At least once; delay/retry/DLQ | Claim/ack in the queue cell |
| **workflow-sleep / timeout** | Absolute time; at least once | By run token/step state |
| **do-alarm** | See below | Governed by the actor SQLite alarm row |

## Queue Dispatch

1. The producer writes messages to the queue cell;
2. The cell-agent's local due loop fetches batches according to the consumer configuration (`max_batch_size`, etc.) and calls `user-runtime.queue()`;
3. Result → ack / retry / DLQ; delayed messages enter the delayed index;
4. Duplicate dispatch is suppressed by the queue cell's claim.

## Cron Dispatch

> **Status (2026-09-15)**: **The full path has been implemented** — scheduler (ADR-076: `internal/cron`, 5-field UTC, materializes slots as `KindCron` timers, `CELLHIVE_CRON_INTERVAL` defaults to 30s) → dispatch (ADR-070: `Projection.CronTargets()` → `cronEnricher` fills worker/bundle → user-runtime `POST /v1/timers/dispatch` → `scheduled(event, env, ctx)`, real workerd e2e). Scope convention is `<ns>/__cron__/<worker>`, occurrence=slot, token deduplication, best-effort with no backfill, runnable on every node.

- The cron configuration is stored in the `__cron__` cell; the owner's cell-agent computes the next trigger time;
- A unique key per minute slot guarantees **single execution per slot**; missed slots are not backfilled.
- Cron HTTP dispatch has a 90-second deadline for work such as waiting for scheduled content and running post-publish callbacks. Each cell-agent processes up to eight Cron scopes concurrently and serializes dispatch within each scope. Cron polls independently of other timers, so it can discover and dispatch newly due scopes while a DO Alarm or another timer is in flight. With the local Timer Runner enabled, the fleet waker hands off reclaimed Cron scopes to that runner.

## DO alarm

> **Status (2026-09-15)**: **The platform shim has been implemented** (ADR-079) — native facet alarm is unavailable, so it uses the `cellhive-do.js` shim instead (set/get/deleteAlarm write the reserved key in object storage) + host reports to cell-agent + unified `KindDOAlarm` timer + `DoAlarmDispatcher` → do-runtime `kind:"alarm"` invokes `alarm()`. The following original design (supervisor read-only access to `_cf_ALARM`) is retained for comparison.

- The alarm row is in actor SQLite (persisted with replication);
- **supervisor reads only the workerd alarm table** to extract due → reports to cell-agent (`alarm_upsert/delete`);
- cell-agent creates the due index in the **waker cell**;
- For items where "owner is dead + due", waker performs **targeted takeover** to an available do-runtime, and the new owner reads the alarm and dispatches it;
- **DOs with alarms are prioritized for residency**.

## Why There Is No Separate scheduler Service

Timing/dispatch is unified in `cell-agent` (ADR-009): it is consistent with cell ownership (the owner dispatches its own cells), avoiding a central dispatch point and global scans; waker only covers dead owners.

## Finalized (ADR-152)

**Queue (Consumers)**
- The local queue notification and deadline tick uses `CELLHIVE_QUEUE_INTERVAL` (default 1s, 0=off); single batch size `CELLHIVE_QUEUE_BATCH` (0=store default); visibility lease `CELLHIVE_QUEUE_LEASE` (0=store default).
- Failed redelivery uses per-consumer `retry_delay` (seconds), falling back to `CELLHIVE_QUEUE_RETRY_DELAY` (default **30s**); explicit `retry({delaySeconds})` takes precedence. `max_batch_timeout_seconds` starts when the oldest message becomes visible, and a full batch dispatches immediately. Omitted or legacy zero `max_retries` means three retries after the initial delivery; exhausted messages move to the DLQ, or are acknowledged and logged when no DLQ exists (ADR-216).
- Semantics: at-least-once (claim→dispatch→ack/retry; if the whole batch fails, the whole batch is redelivered), only the owner consumes (`OwnerGate`), and every store mutation goes through capture proof (ADR-119).

Queue reconciles registered consumers at startup and once per minute, retrying failed discovery after five seconds. Cron checks the control revision at startup and each UTC minute boundary, reloads changed schedules and materializes due slots. Incomplete passes retry at `CELLHIVE_CRON_INTERVAL`.

**Timer (Dispatch)**
- Polling `CELLHIVE_TIMER_INTERVAL` (default 1s, 0=off); per-pass due limit `CELLHIVE_TIMER_BATCH` (default **256**); fired marker retention `CELLHIVE_TIMER_FIRED_TTL` (default **24h**, prevents duplicate dispatch).
- Dispatch is at-least-once: mark as fired only after success; crashes/failures are left for the next round.
- One cron occurrence gets at most `CELLHIVE_CRON_MAX_ATTEMPTS` (default **10**) attempts. On exhaustion the cell writes a fired marker, removes the timer/retry rows, and logs `timer dispatch exhausted` with `retry_scheduled=false`; `0` keeps the legacy unbounded behavior. Tenants can still stop permanent errors early with `controller.noRetry()` (ADR-305).

**Waker (Single fleet wake + dead-node recovery)**
- Polling `CELLHIVE_WAKER_INTERVAL` (default 60s, 0=off); lease TTL = **min(2×interval, 10s)**; per-pass `CELLHIVE_WAKER_BATCH` (default 256); fired TTL `CELLHIVE_WAKER_FIRED_TTL` (default 24h).
- **Backoff**: on consecutive errors, the loop delay grows by `interval·2^fails`, capped by `CELLHIVE_WAKER_BACKOFF_MAX` (default **1m**); it resets immediately after success. Idleness (0 dispatches) does not trigger backoff.

**resident/pinned Policy for timer cells (Decision)**
- **No pinning**: a timer cell is a **normal evictable cell**, managed by the unified `CELLHIVE_MAX_OPEN_CELLS`/`CELLHIVE_CELL_IDLE`/disk budget; correctness does not depend on residency — due items exist in the cell (authoritative) and in the bucket `wake/` index, and waker uses the `wake` index to locate by scope (without listing everything), reopening on demand when necessary.
- Capacity: follows `CELLHIVE_CELLS_PER_NODE` and the disk budget; there is no separate timer quota.

_Last updated: 2026-09-17_
