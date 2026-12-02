# Binding Mapping

Workers see Cloudflare-shaped bindings through `env`; the platform uses a **host adapter** (platform code inside workerd) to translate them into calls to `cell-agent`. A binding is uniquely bound to a specific cell by immutable props.

## Mapping Table

| CF binding | Backend | API shape | Storage | owner |
|---|---|---|---|---|
| **KV** | KV cell | Async | SQLite (`__kv__` cell) | cell-agent node |
| **D1** | D1 cell | Async (`prepare/bind/all/first/run/raw/batch/exec`) | SQLite (`__d1__` cell) | cell-agent node |
| 　└ binding/id | `binding` is only the Worker env key (e.g. `DB`); `database_id` (the API `id`) is the D1 resource/data-cell id. Both deploy validation and runtime use it, never the binding name. | | | |
| 　└ Contract fidelity | `prepare()`/`bind()` are synchronous local objects in the tenant isolate and can be passed directly to `batch()`; typed arrays round-trip as BLOBs; `meta` includes `changes/last_row_id/changed_db/duration`; errors expose `err.name=D1_ERROR` + `err.code` (ADR-163) | | | |
| **R2** | S3-compatible object storage | Async | `r2/<ns>/<bucket>/...` + `r2meta/...` (metadata sidecar) | Object storage |
| 　└ Contract fidelity | All fields of `R2Object/R2ObjectBody` (`key/version/size/etag/httpEtag/uploaded/httpMetadata/customMetadata/checksums` + `text/json/arrayBuffer/blob`); `put` supports `{httpMetadata,customMetadata,md5,sha256}` (validation); `head()`; list `truncated/cursor` + `include` (metadata on demand) + `delimiter`/`delimitedPrefixes` (ADR-163/168) | | | |
| **Queues producer** | Queue cell | Async | SQLite (`__queue__` cell) | cell-agent node |
| **Queues consumer** | `queue()` handler | Dispatch | Same as above | Dispatched by cell-agent |
| **Workflows** | Workflow cell + engine | Async | SQLite (`__workflow__` cell) | cell-agent node |
| **Cron** | cron projection cell | `scheduled()` | SQLite (`__cron__` cell) | cell-agent node |
| **Durable Objects** | do-runtime native facet | **Synchronous SQL**; bindings `env.DO.get(...).fetch()` and **`getByName(...).method(...)` DO RPC** (ADR-080 shard/owner/hint/WS 1012; ADR-162 RPC tagged JSON + native JSRPC) | workerd actor SQLite (working replica) → cell-agent replication | **do-runtime node** |
| **ASSETS** | Object storage (versioned) | Async | `assets/<ns>/<worker>/<token>/...` | Object storage |
| **Service bindings** | workerd JSRPC | Sync/async | — | Target Worker |
| **Vars / Secrets** | Vars, managed secrets captured by the current Worker version, and user-named binding stubs are injected into `env` at load time; a secret overrides a same-named var; secret changes create and deploy a new version (ADR-204) | — | per-version envelope ciphertext in the control cell | cell-agent |
| **AI** | BYO OpenAI-compatible endpoint (`env.AI.run`) | Async | — | cell-agent (`CELLHIVE_AI_URL`/`CELLHIVE_AI_KEY`; no platform-hosted catalog) |

## host adapter Model

- Each binding generates a **binding-scoped facade** at load time, with immutable props (`ns` + binding type/id);
- Tenant code only gets the facade; it **cannot access** internal tokens, backend addresses, or a generic Fetcher;
- The facade is a platform-side RPC entrypoint stub holding trusted private transport (ADR-184) and calls `cell-agent` (`:7001` REST/JSON); the loaded tenant worker's `globalOutbound` remains public-only;
- **ADR-304 stateless amendment is in implementation and acceptance, not deployed**: facades use short-lived `Authorization: Bearer <HS256 JWT>` refreshed by trusted hosts, no legacy scope header/static fallback or broad internal token. Binding claims use exact `ns` and `kind/name`, default audience `cellhive`. Pinned `worker/version/resource` fields remain platform-only with ADR-302 authorization/resource fences. Earlier stateful tests do not validate this amendment.
- One stateless issuer key signs namespace/restricted binding JWTs, no actions/key_version. `kid=issuer/<pattern>` carries exact/prefix `*`/`*` ceilings; fixed maximum TTL86400 seconds. Reject exactly32-hex legacy IDs without fallback; no issuer/namespaces-registry authorization, owner lookup or persistence check. Namespace JWT binding calls still name targets and pass resource-registry/lifecycle checks.
- `issuer/*` with explicit `ns=["*"]` permits all global business operations and operational reads/GC/full metrics; issuer CRUD is removed. New DO grants recheck parents statelessly and sign execution metadata; tickets last at most30 seconds and never outlive parent exp. No instant issuer revocation, only expiry/root rotation; leaked keys require root rotation for containment.
- JWT keys use `HKDF-SHA256(decoded_root_key, nil, "cellhive/jwt/v1/" + kid, 32)`. Retain old `ScopeSecret` derivation only for Hyperdrive non-HTTP credentials, never JWTs. See [security](security.md).
- Naturally concurrent KV `get()`/`getWithMetadata()` calls on one stub in the same microtask are merged into one `POST /v1/kv/get-batch` (at most 256 keys per batch). There is no batching timer; a lone read waits only until the microtask checkpoint. cell-agent performs one owner route and ordered point reads on one SQLite connection/read transaction; missing keys, duplicates, metadata, and `text/json/arrayBuffer` behavior are unchanged.

## Synchronous vs Async

| | API | Notes |
|---|---|---|
| KV/D1/R2/Queue/Workflows/Cron/ASSETS | **Async Promise** | Can go out of process to `cell-agent` (`cell-agent` owns SQLite) |
| **DO `ctx.storage.sql` / `transactionSync`** | **Synchronous** | Must stay inside the workerd process → native facet; persistence via supervisor→cell-agent (see [`durable-objects.md`](durable-objects.md)) |

## Images (local implementation)

Declare `images.binding` in the Worker configuration. Go user-runtime handles image info, transformations, overlays, and text. CellHive stores original images, metadata, and direct-upload reservations in the namespace's `__images__/hosted` cell. No Cloudflare credentials are required.

- `info`, `input`, `transform`, `draw`, `text`, and `output` process image streams. Text takes a TTF, OTF, or WOFF URL reachable under the Worker's outbound policy. WOFF has a 4 MiB decoded limit and each table must match its declared size. HEIC decoding and WOFF2 font processing are temporarily disabled. Hosted HEIC originals remain available through `bytes()` or the `original` variant.
- `hosted` provides uploads, listings with metadata filters, details, original bytes, updates, deletion, signed delivery, and direct uploads. Configure `CELLHIVE_IMAGES_PUBLIC_URL` on user-runtime and route `/_cellhive/images/ticket` to it. Set `CELLHIVE_IMAGES_VARIANTS` and `CELLHIVE_IMAGES_SIGNING_KEYS` consistently on all cell-agents if using custom variants or key names.

Filtered listings can return an empty page. Continue with the returned `cursor` whenever `listComplete` is `false`.
- When the application drops its last reference to an image, call `await env.IMAGES.hosted.image(id).delete()`. The image disappears from the library and existing delivery links stop working, even if the ID is reused. Uploaded images have no idle expiry. Later uploads can remove expired direct-upload reservations. CellHive's storage retention and GC policy governs when historical bytes are reclaimed.

Local limits, focus and foreground algorithms, text layout, animation overlays, and encoding may differ from Cloudflare. Workers and Durable Objects use the same binding. Configure `CELLHIVE_DISPATCH_URL` on do-runtime to reach the internal user-runtime listener. Set `CELLHIVE_IMAGES_PUBLIC_URL` on both runtimes if Durable Objects need signed delivery or direct-upload URLs. `cellhive dev` (Miniflare) lacks this binding. See the [runnable example](../../examples/images/README.md) and [full limits](../bindings.md#images本地实现).

## Unsupported (Explicitly Rejected)

`Vectorize`, `AI Search`, `Dispatch Namespaces`, `Secrets Store`, `send_email`, `Browser Rendering`, `Cache API`, `Python Workers`, `Analytics Engine`, etc. (consistent with the workerd exposure surface). **Hyperdrive is supported** (`connectionString` + host/port/user/password/database; the origin URL is stored in the control plane as a registered resource with **envelope encryption**, resolved by name, ADR-125/129).

**Local connection reuse (ADR-130)**: the platform does not perform pooling; ordinary workerd handlers **cannot** reuse connections across requests (request-scoped I/O), but **Durable Objects can**—store the connection returned by `connect()` in a DO instance field and reuse it for the lifetime of the DO (including pools provided by the driver). Shape:

```js
import { DurableObject } from "cloudflare:workers";
import { connect } from "cloudflare:sockets";
export class DbPool extends DurableObject {
  async fetch(req) {
    if (!this.conn) {                      // One (or N) connections per DO instance
      this.conn = connect("db.internal:5432");
      this.w = this.conn.writable.getWriter();
      this.r = this.conn.readable.getReader();
    }
    // ...use this.w/this.r to run the query protocol, reused across requests...
  }
}
```
Connections follow the DO lifecycle (rebuilt on eviction/redeploy/owner change; `/v1/do/abort` disconnects immediately). By default only public egress is allowed; `CELLHIVE_TENANT_OUTBOUND=public,private` can allow private network source databases (relaxes I-09, an operations decision).

## Assets Service (ADR-069, Implemented)

After the loader resolves the active version, if `assets_sha` is non-empty, **assets take precedence**: path normalization + directory index, content-type by extension, ETag/`If-None-Match`→304, `_headers` (path blocks overlay response headers), `_redirects` (301/302 + `200` rewrite + splat), and on miss **fall back to worker**. Bytes go through the internal cell-agent `GET /v1/internal/asset` (no direct bucket access). **Route configuration (ADR-071)**: `not_found_handling` (`none`/`404-page`→`/404.html` 404/`single-page-application`→`/index.html` 200), `run_worker_first` (bool or list of path prefixes; after worker 404, fall back to assets). CLI `--assets-not-found/--run-worker-first/--run-worker-first-path`. End-to-end tested against real workerd.

## Cron → scheduled() (ADR-070, Implemented)

`Version.Crons` (CLI `--cron`) → `Projection.CronTargets()`; for `KindCron` timers (scope convention `<ns>/__cron__/<worker>`), cell-agent adds `worker`+`bundle_sha` at dispatch time → user-runtime `POST /v1/timers/dispatch` → workerLoader loads → `scheduled(event, env, ctx)`. **Consumer configuration/dead letter (ADR-072)**: `Consumer{Queue,MaxRetries,DeadLetterQueue,MaxBatchSize,MaxConcurrency}`; when the runner reaches the limit, it sends to DLQ (same ns `Send`) or drops with an alert; `max_concurrency` is the upper limit of **concurrently in-flight batches** per queue (default 0/1=serial, ADR-112). CLI `--consumer <queue>[:maxRetries[:dlq[:maxConcurrency]]]`. **Scheduler (ADR-076)**: `internal/cron` materializes slots from 5-field UTC expressions into `KindCron` timers (`CELLHIVE_CRON_INTERVAL` default 30s, idempotent, no catch-up runs).

## To Be Refined

- Consolidated table of REST endpoints/error codes for each binding (currently spread across ADRs);
- service binding: version freezing (ADR-104 pin at deployment) + **target-side allowlist** (ADR-144, `cellhive service-acl`; same ns allowed by default, cross-ns requires authorization; target written as `ns/worker`). Entrypoint-level ACLs are not further subdivided.

## Queue Consumer Dispatch (ADR-067, Implemented)

## Vectorize (ADR-158, Implemented)

Index = **registered resource** (kind `vectorize`) + **immutable configuration** `{dimensions(1..1536), metric(cosine|euclidean|dot-product)}` (stored in the control plane with envelope encryption):

```bash
cellhive vectorize create acme docs --dimensions 768 --metric cosine
cellhive vectorize insert acme docs --file vectors.ndjson     # {"id","values","metadata"?,"namespace"?} one per line
cellhive vectorize query  acme docs --vector "0.1,0.2,..." --top-k 5 --return-values --return-metadata all
cellhive vectorize info   acme docs                           # dims/metric/vectorCount/namespaces/metadata indexes
```

Binding (Workers side, CF-compatible):

```js
export default {
  async fetch(req, env) {
    await env.INDEX.upsert([{ id: "a", values: [...], metadata: { lang: "en" }, namespace: "eu" }]);
    const r = await env.INDEX.query([...], { topK: 5, returnValues: true, returnMetadata: "indexed", filter: { lang: "en" } });
    const byId = await env.INDEX.queryById("a", { topK: 3 });
    const got  = await env.INDEX.getByIds(["a"]);
    const del  = await env.INDEX.deleteByIds(["b"]);
    const d    = await env.INDEX.describe();          // { dimensions, metric, vectorCount, ... }
    const lv   = await env.INDEX.listVectors({ count: 100, cursor });
  },
};
```

- **config**: `vectorize: [{ binding: "INDEX", index_name: "docs" }]` —— **env key = binding name, resource = `index_name`** (scoped token is minted with the index name; validation gate looks up registration by `index_name`); `--vectorize INDEX=docs` (wrangler prefix/`--config` both supported).
- **score semantics (consistent with CF)**: `cosine` = cosine similarity (**larger is closer**); `euclidean` = distance (**smaller is closer**); `dot-product` = inner product (larger is closer). `returnMetadata: "none" | "indexed" | "all"` (legacy boolean `true`→`all`); `topK` defaults to 5, ≤100 without payload, ≤50 with values/metadata.
- **filter**: `$eq/$ne/$in/$nin/$lt/$lte/$gt/$gte`, implicit `$eq`, dot-notated nested paths, implicit AND across multiple keys, string ranges (prefix search). `namespace` is an independent partition (before metadata filtering).
- **Storage and retrieval (ADR-159, CGo + official SQLite `vec1`)**: in the index cell (`<ns>/__vectorize__/<index>`), the `vectors` table is the **source of truth** (float32 `raw` + metadata + namespace), and `vec USING vec1(embedding, ns)` is the derived ANN index. Default is **flat exact scan** (already about 8× faster than the old Go KNN: 20k×256/K=10 about **6.3ms**); `cellhive vectorize rebuild` uses `vec1_train` to build an **IVFADC+OPQ** model (`--buckets/--quantizer/--codesize/--nprobe`), with queries around **0.22ms** (same data, ≈210× vs the old implementation); `cellhive vectorize drop-ann` returns to flat. The `ann` field in `describe`/`stats` shows the current model.
- **Metric/filtering differences**: `dot-product` is **not supported** (`vec1` only has l2/cos), and `create` fails explicitly; namespace is a metadata column in `vec1` and is **pushed down into the index**; other metadata filters are **post-filters** (4× oversampling, not guaranteed to return a full topK—CF filters first); metadata indexes are **not enforced** (catalog retained for CF compatibility; 64B truncation of indexed strings is not simulated).
- **Operations**: `GET /v1/vectorize/stats` returns index metrics such as dimensions, vector count, and disk usage (ADR-157). It accepts the display `name` or `resource_id`, with `resource_id` taking precedence when both are supplied. Also available are `GET|POST|DELETE /v1/vectorize/metadata-index(es)` and `cellhive vectorize info|stats`. After `resource delete` revokes the resource, binding calls fail closed (403).
- **dev**: Miniflare only has the config schema (workerd has no vectorize service); when `cellhive dev` encounters vectorize, it **fails explicitly and exits**; for local debugging, use `cellhive vectorize` against a real namespace.

**Per-domain stats `GET /v1/<kind>/stats` (ADR-157)**: all read-only, metadata-only (PRAGMA/stat/schema/bounded lists), and does not decode row data. Common fields come from `cellstore.DiskStats`: `page_size`/`page_count`/`size_bytes`/`freelist_pages`/`freelist_bytes`/`main_bytes`/`wal_bytes`/`total_bytes`/`journal_mode` (WAL is separate because cellstore disables autocheckpoint, so `page_count` underestimates). Per-domain additions:
- **KV**: `expires_indexed`, `expired`, `next_expiry_ms` (`kv_expires` partial index), `rows_estimate` (dbstat leaf-page `ncell`; skip above 20000 pages and return `estimate_note`); `keys=count(*)` is returned only with `?exact=1`.
- **D1**: `tables`/`table_names`/`indexes`/`auto_indexes`/`schema_version`/`user_version`/`sqlite_version`; `?tables=1` appends per-table `pages`/`payload_bytes`/`rows_estimate` (dbstat; skip above the threshold). cellstore internal tables (`kv`/`cell_meta`) and `sqlite_*` are not counted in `tables`.
- **Queue**: `depth`/`visible`/`leased`, `oldest_visible_ms` (lag metric), `max_attempts`, `dead_letter_queue`/`dead_letter_depth`/`dead_letter_visible`/`dead_letter_oldest_visible_ms`, `disk`.
- **R2**: by default, persistent estimated `objects`/`bytes` tracked from first write (`estimated:true`, `baseline:"from_first_tracked_write"`); existing objects are not backfilled. `?scan=1`, `prefix`, or `limit` selects the earlier bounded List diagnostic (`truncated`/`cursor`/`listing_ms` and multipart counts; default limit 1000, maximum 10000). The `r2/.mpu/` staging area is not visible to user List operations.
- **Workflow**: `disk` + `instances_estimate` (dbstat); `?exact=1` returns `instances`+`by_status`.
- **Hyperdrive**: `registered`/`has_config` (never returns the origin URL).
- **DO**: `indexed_objects`/`classes`/`workers`/`available` (`available:false` when the object index ADR-109 is disabled).

**Resource revocation (ADR-156)**: `resource delete` deletes the control-plane registration + derived binding rows and writes a tombstone to `revoked_resources`; binding resolution **checks the tombstone first**, so even if that binding is still present in immutable version metadata (or that worker is redeployed), it **remains fail-closed** until `resource create` is run again to unblock it. Data cells (KV entries/queue messages/DO SQLite) are **not deleted**; queue consumers stop because the resource is no longer listed by `ResourcesByKind`.

**Batch shape and per-message results (ADR-154/155)**: the `batch` passed to `queue(batch, env, ctx)` keeps an **array shape** (`length`/indexes, backward-compatible) and additionally provides `batch.messages`, `batch.queue`, `batch.ackAll()`, and `batch.retryAll({delaySeconds})`; each message has `message.ack()` and `message.retry({delaySeconds})`. Messages not explicitly handled are **implicitly acked** on successful return, and requests exceeding `max_retries` are re-enqueued into the DLQ. `message.body` is typed by content-type (JSON → object, text → string, others → byte array). Delayed production: `env.QUEUE.send(body, {delaySeconds})` (not visible before `visible_at_ms`).

cell-agent's `queue.Runner` checks a queue on an owner-side notification or local deadline and reconciles registered consumers at startup and once per minute. When a batch is ready it resolves the current consumer, claims messages under a lease, and POSTs it to **`/v1/queues/dispatch`** at `CELLHIVE_DISPATCH_URL`; on success it `Ack`s, and on failure it `Retry`s the entire batch (**at-least-once**). The body contains `(namespace, queue, worker, bundle_sha, version, messages)` (worker/bundle/version are resolved by `Projection.QueueTargets()`, ADR-067/112/127). user-runtime directly loads that active version and calls its `queue()` handler. The body does not carry bindings; on load, user-runtime calls `GET /v1/internal/worker/bindings` with `(ns, worker, version)` to fetch that version's binding spec and inject it into env (ADR-128, fail-open), so the env for `queue(batch, env)` is consistent with fetch. Configuration: `CELLHIVE_QUEUE_INTERVAL` (default 1s, 0 disables). **Implemented**: user-runtime `/v1/queues/dispatch` (ADR-067); retry limit + dead letter (`DeadLetterQueue`, ADR-072, `internal/queue/runner.go`).

_Last updated: 2026-09-24_

## Binding implementation (ADR-090, RPC entrypoint env)

Tenant bindings are no longer HTTP facades: the platform worker exports `WorkerEntrypoint` capability classes, and `ctx.exports.X({props})` generates props binding stubs placed into **the env of the loaded tenant worker**.

- **KV / R2 / Queue**: entrypoint stubs (`workerd/platform/bindings.js`); R2 `get()` returns an `RpcTarget` body. **D1** database calls still use a props-bound entrypoint, while the generated wrapper uses `makeD1FromStub()` to rebuild synchronous `prepare()`/`bind()` statement objects in the tenant isolate, preventing ORM `batch()` calls from receiving non-serializable `RpcPromise` values. Tenant fetch and DO `this.env`/constructor `env` all see these bindings.
- **DO namespace / Workflow**: the CF API requires synchronous `idFromName`, which cannot cross RPC, so generated `bindings-wrapper.js` patches the importable `env`. Both hosts use the same mechanism (do-runtime `bindings-wrapper.js`; user-runtime `queue-wrapper.js`/`workflow-wrapper.js`).
- **ServiceBinding**: `env.SVC.fetch()` and `env.SVC.<method>()` (Proxy forwarding) → cell-agent `/v1/service/{fetch,run}` (scope kind=service) → user-runtime `/v1/services/{fetch,run}` → target worker / its named entrypoint (same namespace); `binding.entrypoint` specifies the target entrypoint.
- **R2 list**: `env.BUCKET.list({prefix,limit,cursor,startAfter})` → `/v1/r2/list` returns `{objects,truncated,cursor}` (cursor is exclusive; sizes come from the list response, ADR-145).
- **R2 presign**: `env.BUCKET.createPresignedUrl(key,{expiresIn})` → cell-agent `/v1/r2/presign` → bucket `PresignGet` (self-hosted backend returns a short-lived read URL).
- **Log tail**: trusted hosts attach `workerd/platform/log-tail.js` as a real `Fetcher` in each dynamic Worker's `WorkerCode.tails`. It captures `console.*`/exceptions into the platform ring and optional OTLP export; identity, log token, URL, and private transport never enter tenant env (ADR-185).
- **AI (BYO)**: `env.AI.run(model, inputs)` → `<AI_URL>/chat/completions` (OpenAI-compatible, `AI_KEY` Bearer), returns `{response,model,usage}`; `inputs.messages` or `{prompt}`.

## Hyperdrive: drivers and compatibility (2026-10-21)

By default CellHive's Hyperdrive only exposes the **origin** `connectionString`; there is no edge connection pool, proxy or global acceleration.

### Optional: ProxySQL proxy mode

Default is `direct` (origin, no behavior change). Enable when a shared pooler is available:

```bash
CELLHIVE_HYPERDRIVE_MODE=proxy
# one protocol
CELLHIVE_HYPERDRIVE_PROXY=postgres://proxysql:6133
# or both protocols in one variable, selected by scheme
CELLHIVE_HYPERDRIVE_PROXY=postgres://proxysql:6133,mysql://proxysql:6033
```

- host/port are rewritten to the protocol pooler; **database/user/password/query are preserved**;
- PostgreSQL and MySQL use separate ProxySQL listeners (6133/6033);
- a scheme with no matching entry fails closed;
- a bare `host:port` remains PostgreSQL back-compat; MySQL requires `mysql://`;
- when multiple resources share a database name, `CELLHIVE_HYPERDRIVE_DB_MODE=binding` yields `hd_<resource>`; MySQL keeps the origin schema;
- with workerd, `mysql2` needs `disableEval: true` (workerd forbids `new Function`) and generally a CJS require shim for Node builtins; verified with `mysql2` + ProxySQL;
- With `CELLHIVE_PROXYSQL_ADMIN`, Hyperdrive resource create/delete automatically upserts/deletes ProxySQL `mysql_servers`/`mysql_users` or `pgsql_servers`/`pgsql_users` and runs `LOAD ... TO RUNTIME`; `CELLHIVE_PROXYSQL_SAVE=1` also persists.\n- ProxySQL admin credentials, backend pool settings and query rules remain operator-managed; sync failures are currently logged without rolling back the resource create.
- restart cell-agent after changing the mode. To use a real Postgres driver on stock workerd:

1. the version must set `compatibility_flags: ["nodejs_compat"]`;
2. tenant egress must reach the database (`CELLHIVE_TENANT_OUTBOUND` needs `private`/`local` for a local/private DB);
3. **postgres.js** is recommended (pure ESM with a `workerd` export):
   ```js
   import postgres from "postgres";
   const sql = postgres(env.HYPERDRIVE.connectionString, { max: 4 });
   const rows = await sql`select 1 as ok, current_database() as db`;
   await sql.end({ timeout: 2 });
   ```
   esbuild: `--conditions=workerd --external:cloudflare:sockets --external:node:*`.

4. **node-postgres (`pg`)** also works with `pg-cloudflare`'s `workerd` export plus a tiny require shim:
   ```js
   // pgshim.js — must run before importing "pg"
   import * as events from "node:events";
   import * as util from "node:util";
   import * as crypto from "node:crypto";
   import * as buffer from "node:buffer";
   import * as stream from "node:stream";
   import { CloudflareSocket } from "pg-cloudflare";
   globalThis.require = (name) => ({ events, util, crypto, buffer, stream, net: {}, tls: {}, dns: {}, fs: {}, path: {}, os: {}, readline: {}, "pg-cloudflare": { CloudflareSocket } })[name] || {};
   ```
   ```js
   import "./pgshim.js";
   import { Client } from "pg";
   const c = new Client(env.HYPERDRIVE.connectionString);
   await c.connect();
   const r = await c.query("select 1 as ok, current_database() as db");
   await c.end();
   ```
   esbuild: `--platform=neutral --main-fields=main,module --conditions=workerd --external:cloudflare:sockets --external:node:* --external:events --external:util --external:crypto --external:buffer --external:stream --external:net --external:tls --external:dns --external:fs --external:path --external:os --external:readline`.

Both were verified against a real Postgres 17 with `select 1, current_database()`. Pooling (`max`) is **per-isolate**, not Cloudflare's global Hyperdrive pool.
