# Operations Runbook

## DLQ, resource cleanup and Queue/Cron execution records

CellHive-specific admin extensions (`:8082`, `x-cellhive-admin-token` or configured JWT):

- `GET /v1/queue/dead-letters?namespace=acme&queue=jobs&limit=100&cursor=...`: read-only preview of the configured DLQ. Use `direct=1&queue=dlq` for an independent DLQ resource. Message bodies are base64; source queue/attempt/timestamp fields are retained.
- `POST /v1/queue/dead-letters/ack?namespace=acme&queue=jobs`, JSON `{"message_ids":["id"]}`: idempotent selected ack, 1..100 IDs. It cannot cancel already executing handlers.
- KV/Queue resource DELETE revokes immediately and returns a cleanup job. Query `GET /v1/control/resource/cleanup?namespace=acme&kind=queue&name=jobs`; retry `POST /v1/control/resource/cleanup/retry?...`. The job is pending/running/failed/complete with errors/backoff/attempts. Recreate is blocked until complete. Independent DLQ resources remain; only provably source-owned dead letters are removed.
- Invocation attempts are OTLP log records. There is no `GET /v1/control/invocations` endpoint and no `__invocations__` cell. Node-wide `CELLHIVE_INVOCATION_LOGS` (default on) controls Queue/Cron/Workflow and HTTP fetch summaries (ADR-239, 2026-11-20 revision). Field-level formats are in the Chinese runbook [operations.md](../operations.md) section “OTLP 日志格式”.

See that runbook for the current cleanup, invocation and rollout contract. The 2026-10-15 spec under `superpowers/` is historical.

Queue regrouping is followed with `cellhive.logical_id` and `cellhive.attempt`. `cellhive.producer_links` carries producer request/trace ids. Handler return values are not logged; only ack and retry counts are. Retirement GC obligations survive namespace purge; local generation-bound admission and destination transaction validation fence offline cache reuse, stale claimed batches and delayed source-incarnation transfers.

## Startup

```bash
# Single local node; keep the generated root key durable and private.
CELLHIVE_ROOT_KEY="$(openssl rand -base64 32)" CELLHIVE_NODE_ID=node-1 \
  CELLHIVE_BUCKET_DIR=./.cellhive/bucket ./bin/cell-agent
```

Run `python3 scripts/deploy-preflight.py compose|k8s|helm` with the same root key/profile before deployment; see [`deployment.md`](deployment.md) for Compose, cluster rollout, and S3 bucket initialization. Multiple cell-agent nodes cannot each use a private `/data/bucket`: they require the same S3 bucket with validated conditional writes/deletes, unique node IDs, and a Pod-reachable `CELLHIVE_PEER_URL`. do-runtime may scale behind one Service: the Service provides an arbitrary entrypoint, while the Pod advertise address in the owner record provides directed forwarding. Without a working Kubernetes API, rendering is not live-cluster validation.

Startup order: bucket provisioned and probed → cell-agent → gated do-runtime → user-runtime → operator edge. With one replica, a PDB `minAvailable:1` prevents voluntary eviction; schedule downtime for node maintenance and never casually delete the authoritative PVC.

## Diagnostics

```bash
# 对象存储探针：条件创建/CAS/reject-stale/ranged read + 条件删除（ADR-135）
bin/cellhive diagnose

# 查看节点 lease / owner（运维，允许 List）
curl -s -H 'x-cellhive-internal-token: <token>' 'http://cell-agent:7001/v1/internal/resolve?scope=demo/__kv__/main'

# 每域运维统计（ADR-157；metadata-only，读不放大）：尺寸/页/表/积压
bin/cellhive d1 info demo app --tables
bin/cellhive kv namespace stats demo KV --exact
bin/cellhive queue stats demo jobs
bin/cellhive r2 bucket stats demo media           # estimated usage since tracking began; no List
bin/cellhive r2 bucket stats demo media --scan --limit 1000  # bounded List diagnostic

# 向量索引 ANN（ADR-159）：默认 flat 精确扫描；重建为 IVFADC/OPQ 后查询快一个量级
bin/cellhive vectorize rebuild demo docs --buckets 1024 --quantizer opq --codesize 32 --nprobe 0.05
bin/cellhive vectorize stats   demo docs          # stats.ann 显示当前模型
bin/cellhive vectorize drop-ann demo docs         # 回到 flat
```

## Graceful Shutdown (drain)

1. Send SIGTERM to `cell-agent`;
2. The node is marked draining and competes for the bucket `fleet/drain-token.json`;
3. Migrate cells in batches: stop new routing → wait for in-flight requests → publish snapshot → release owner → ask peers to claim;
4. Exit after confirming replication/snapshot completion; K8s `terminationGracePeriodSeconds ≥ 120`.

`do-runtime` SIGTERM: stop new requests → wait for in-flight requests (≤8s) → flush WAL → release owner → kill workerd.

## Takeover (Unexpected Node Death)

- Node lease expires (≤10s) → other nodes use conditional writes to claim owner (epoch+1);
- If the predecessor has an open node-log → perform **recovery** first (seal followers, upload retained segments, mark sealed) → then restore;
- Monitor takeover logs/audit (`cellhive_takeover_total` is a planned metric; see `docs/observability.md`).

## Upgrade (Rolling)

1. **reader-before-writer**: deploy the new reader first (able to read old LTX/owner records);
2. Wait for old readers to drain;
3. Then deploy the new writer;
4. Rollback safety: **read/write version skew ≤1** (ADR-034).

Roll each service according to `docs/deployment.md`; replace `do-runtime` elastic nodes one by one (wait for `restoring=0` first).

### Resource ID cutover with brief downtime

1. Pause incoming requests and control-plane changes. Drain and stop every old cell-agent. Verify the deployment controller will leave the old version stopped.
2. Start the new cell-agents once all old processes have exited. Check `/readyz`, the control owner version, and reads and writes against existing resources before reopening traffic and resource creation.
3. After the first UUID is allocated, rollbacks require a version that supports fixed resource IDs and their runtime routes.

## Bucket Failure/Migration

- Bucket unreachable: the node self-fences and exits after the lease expires (supervisor restarts it);
- Changing buckets: **online switching is not supported**; downtime migration is required (copy objects, then switch configuration). The independent backup bucket role and archive write path are not implemented.

## Common Issues

| Symptom | Troubleshooting |
|---|---|
| claim continuously returns `owner_live` | The predecessor has not expired; wait for the lease TTL or confirm the predecessor process |
| Frequent `epoch_mismatch` | Node clock/lease renewal anomaly, or owner drift |
| Output gate timeout | Check follower reachability, bucket latency, and `pressured` |
| Slow cold activation | Page miss; check paging and object layout |
| High write latency | A single node acks after the local spool fsync; the object can lag by one upload interval. Check the ensemble size |
| `list_calls_total > 0` | Code regression: hot paths should not List |
| host returns 404 | host is not registered (`cellhive domain ls`); built-in domains require `CELLHIVE_BASE_DOMAIN` and a wildcard at the edge |
| `diagnose` names `conditional delete (reject-stale)` | The bucket **ignores `If-Match`** (conditional delete degrades to unconditional); switch provider/endpoint, because owner conditional release and fencing depend on this semantic |
| Worker disappears again after being deleted and redeployed | purge job race; after ADR-135, purge only applies to entities that are still soft-deleted, and deploy cancels the job (if it still reproduces, report it as a bug) |

_Last updated: 2026-09-25_


### Bundle upload cancellation and retries

After object I/O has a known outcome, `POST /v1/control/bundle` durably completes its upload exclusion with a separate budget of up to ten seconds. A retry for the same SHA can point-read and verify the complete existing bytes, then resume deployment references. `verified-upload-pinned` in `GET /v1/control/reclamation` means the content is verified and an unresolved upload exclusion still prevents GC. Publication can proceed in this state. Missing or mismatched content and uncertain deletion continue to reject publication. The GC exclusion remains until the original I/O is proven finished.
