// CellHive do-runtime — native Durable Object host with ownership fence (ADR-077/078).
//
// A host actor (class Host) runs tenant Durable Objects as facets: the tenant DO
// class is loaded from the immutable bundle via workerLoader
// (getDurableObjectClass lives on the loaded WorkerStub), and facets.get(...)
// gives a stub to the tenant object. Storage is workerd's local-disk SQLite.
//
// Ownership follows WDL's design (docs/modules/durable-objects): a class's
// objects are sharded across host actors; a single owner lease with a monotonic
// generation (epoch) fences stale owners. CellHive stores the lease in the
// object store via cell-agent (not Redis). A pre-dispatch guard renews when the
// lease is nearly expired and fails closed (owner_unavailable) otherwise.
//
// Internal endpoints (internal role token):
//   POST /v1/do/invoke   { namespace, worker, bundle_sha, class, id, request? }
//   POST /v1/do/renew    renew all held leases
//   POST /v1/do/drain    stop new work, wait in-flight, release leases

import { DurableObject, WorkerEntrypoint } from "cloudflare:workers";
import { bindingStub } from "bindings.js";
import { authorized, bearer, verifyJWT, internalHeaders } from "jwt.js";
import {
  decode, encodeRPC, encodedSize, MAX_RPC_BYTES,
  MAX_DO_ENVELOPE_BYTES,
  RPC_METHOD_RE, RPC_RESERVED_METHODS,
} from "rpc-codec.js";
import { startSpan, endSpan, flushSpans, traceparentForSpan, postTelemetry } from "telemetry.js";
import { budgetErrorBody, checkedWorkerGet, workerLimits } from "budget.js";
import { BINDING_INIT_SOURCE, CountLRU, cacheSource, sourceCache, quotaSource, tenantModules } from "lifecycle.js";

export { KV, D1Database, R2Bucket, QueueProducer, ServiceBinding, AI, Images, DurableObjectNamespace, WorkflowBinding, Vectorize } from "bindings.js";
export { TenantTail } from "log-tail.js";
import { tailQuery, readLogCapture } from "log-tail.js";

const SHARD_COUNT = 16;
// Owner lease TTL. Longer TTLs reduce renew churn and tolerate a slow/partitioned
// cell-agent; shorter TTLs fail over faster. WDL uses 120s for DO ownership.
const LEASE_TTL_S = 30;
function leaseTtlS(env) {
  const n = Number(env && env.DO_LEASE_S);
  return Number.isFinite(n) && n > 0 ? n : LEASE_TTL_S;
}
const GUARD_MS = 3000;
// In-memory registry/bundle cache bounds: the durable object index and the
// bucket bundle are the authorities; these caches only avoid re-work.
const SEEN_MAX = 10000;
// Facet stubs keep workerd isolates reachable from the host. The version map
// must remain complete for ADR-081 (a dropped version would reuse a resident
// facet after a deploy), but it is tiny strings; the stub map is the one that
// grows with every touched object. Keep it count-bounded: dropping a stub does
// not abort the facet, so SQLite and active WebSockets are preserved, and the
// next access reuses the resident facet or cold-loads it via ctx.facets.get.
const FACET_CACHE_MAX = 512;
const FACET_IDLE_MS = 10 * 60 * 1000;
const FACET_SWEEP_MS = 60 * 1000;
const BUNDLE_CACHE_MAX = 64;
const DRAIN_WAIT_MS = 8000;
const HINT_TTL_MS = 30000;
function ownerURL(address) {
  const value = String(address || "").replace(/\/$/, "");
  return /^https?:\/\//i.test(value) ? value : "http://" + value;
}

const claims = new Map(); // scopeKey -> { epoch, expiryMs, spec, shard }
const pendingClaims = new Map(); // scopeKey -> claim and cold restore promise
const hints = new Map(); // scopeKey -> { address, expiry } (owner hint, ADR-080)
const boundRouters = new Set(); // host_id reported to the supervisor (per isolate)
const boundActors = new Set(); // host_hash reported to the supervisor (per isolate)
const seen = new CountLRU(SEEN_MAX); // objectKey -> { namespace, worker, class, storage_class, storage_id, shard, id } (registry, ADR-082)
// A workerLoader entry can outlive the last native DO facet that used it.
// Track those references explicitly so version churn can retire the loaded
// Worker isolate instead of retaining one native isolate per historical build.
const loadedWorkers = new Map(); // loader id -> { loaded, refs:Set<string> }
let inflight = 0;
let draining = false;

function retainLoadedWorker(loaderId, ref, loaded) {
  let state = loadedWorkers.get(loaderId);
  if (!state) {
    state = { loaded, refs: new Set() };
    loadedWorkers.set(loaderId, state);
  } else if (!state.loaded && loaded) {
    state.loaded = loaded;
  }
  state.refs.add(ref);
}

function releaseLoadedWorker(loaderId, ref) {
  const state = loadedWorkers.get(loaderId);
  if (!state) return;
  state.refs.delete(ref);
  if (state.refs.size !== 0) return;
  loadedWorkers.delete(loaderId);
  try {
    const control = state.loaded?.getEntrypoint?.("CellHiveLifecycle");
    const pending = control?.retire?.();
    if (pending && typeof pending.catch === "function") pending.catch(() => {});
  } catch (e) {
    // The worker may already have been unloaded by workerd.
  }
}

// do-runtime metrics (ADR-166), reported best-effort to the supervisor after
// each invocation. Counters are deltas since the last report; wsNet is
// opens - closes so the supervisor can keep a gauge.
const doStats = { alarmsOk: 0, alarmsError: 0, gateTimeouts: 0 };
let wsNet = 0;
const doStatsReported = { alarmsOk: 0, alarmsError: 0, gateTimeouts: 0, wsNet: 0 };

async function reportDoStats(env) {
  const base = env.GATE_URL || "";
  if (!base) return;
  const delta = {
    alarms_ok: doStats.alarmsOk - doStatsReported.alarmsOk,
    alarms_error: doStats.alarmsError - doStatsReported.alarmsError,
    gate_timeouts: doStats.gateTimeouts - doStatsReported.gateTimeouts,
    ws_sessions: wsNet - doStatsReported.wsNet,
  };
  doStatsReported.alarmsOk = doStats.alarmsOk;
  doStatsReported.alarmsError = doStats.alarmsError;
  doStatsReported.gateTimeouts = doStats.gateTimeouts;
  doStatsReported.wsNet = wsNet;
  if (!delta.alarms_ok && !delta.alarms_error && !delta.gate_timeouts && !delta.ws_sessions) return;
  try {
    await postTelemetry(base.replace(/\/$/, "") + "/internal/do/stats", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify(delta),
    });
  } catch (e) {
    /* best-effort; the next invocation re-reports */
  }
}

// GET /ready is the readiness/drain probe for rolling updates (ADR-156): 503
// while draining (POST /v1/do/drain) or while cell-agent is unreachable.
let readinessFailures = 0;
let readinessLastLog = 0;

function readinessFailure(kind, started, details = {}) {
  const diagnostic = { failure_kind: kind, elapsed_ms: Date.now() - started, ...details };
  readinessFailures++;
  if (readinessFailures === 1 || Date.now() - readinessLastLog >= 30000) {
    readinessLastLog = Date.now();
    console.warn(JSON.stringify({ event: "do_readiness_failed", failures: readinessFailures, ...diagnostic }));
  }
  return json({ ready: false, reason: "cell_unreachable", ...diagnostic }, 503);
}

async function ready(env) {
  if (draining) return json({ ready: false, reason: "draining" }, 503);
  const started = Date.now();
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), 800);
  try {
    const r = await fetch(String(env.CELL_URL).replace(/\/$/, "") + "/readyz", { method: "GET", signal: controller.signal });
    // The probe only needs status. Explicitly release the body/connection;
    // never log the backend body, URL, credentials or raw exception text.
    try { await r.body?.cancel(); } catch (_) { /* status already received */ }
    if (!r.ok) return readinessFailure("http", started, { upstream_status: r.status });
  } catch (e) {
    const kind = controller.signal.aborted ? "timeout" : "network";
    const name = String(e?.name || "Error").replace(/[^a-zA-Z0-9_]/g, "").slice(0, 64);
    const ref = /reference = ([a-z0-9]{1,64})/i.exec(String(e?.message || ""))?.[1];
    return readinessFailure(kind, started, { error_name: name, ...(ref ? { error_reference: ref } : {}) });
  } finally {
    clearTimeout(timeout);
  }
  if (readinessFailures) {
    console.info(JSON.stringify({ event: "do_readiness_recovered", failures: readinessFailures, elapsed_ms: Date.now() - started }));
    readinessFailures = 0;
  }
  return json({ ready: true, projection_age_ms: 0, cell: "ok" });
}

// Live log-capture demand (ADR-238): DO facets attach native Tail only while a
// subscription exists. A facet's code class is fixed once its container is
// created, so this gate applies to a facet's cold load; toggling affects later
// facet instances, not ones already resident (no destructive facet abort).
const LOG_CAPTURE_POLL_MS = 1000;
let captureMode = "tail";
let captureWorkers = new Set();
let capturePolledAt = 0;
let captureInflight = null;
let captureOK = false;

async function pollLogCaptureOnce(env) {
  try {
    const body = await readLogCapture(env);
    captureMode = body && (body.mode === "all" || body.mode === "off") ? body.mode : "tail";
    captureWorkers = new Set(body && Array.isArray(body.workers) ? body.workers : []);
    captureOK = true;
    return true;
  } catch (e) {
    return false;
  }
}

function maybePollLogCapture(env, ctx) {
  if (captureInflight) return;
  const now = Date.now();
  if (now - capturePolledAt < LOG_CAPTURE_POLL_MS) return;
  capturePolledAt = now;
  const p = pollLogCaptureOnce(env).finally(() => { captureInflight = null; });
  captureInflight = p;
  if (ctx && typeof ctx.waitUntil === "function") ctx.waitUntil(p.catch(() => {}));
}

async function refreshLogCapture(env) {
  if (captureInflight) { await captureInflight.catch(() => {}); return captureOK; }
  const now = Date.now();
  if (now - capturePolledAt < LOG_CAPTURE_POLL_MS) return captureOK;
  capturePolledAt = now;
  const p = pollLogCaptureOnce(env).finally(() => { captureInflight = null; });
  captureInflight = p;
  return p;
}

function tailEnabled(env, ns, worker) {
  if (env.CH_LOG_CAPTURE === "0") return false;
  if (env.FILE_LOG_TOKEN) {
    const mode = String(env.CH_TAIL_CAPTURE || "all");
    if (mode === "off") return false;
    if (mode === "all") return true;
  }
  if (captureMode === "all") return true;
  if (!captureOK) return true; // endpoint unavailable: preserve legacy behavior
  return captureWorkers.has(ns + "/" + worker);
}

export default {
  async fetch(req, env, ctx) {
    maybePollLogCapture(env, ctx);
    const url = new URL(req.url);
    if (req.method === "GET" && url.pathname === "/v1/internal/logs/events") return tailQuery(req, env);
    if (url.pathname === "/healthz") return new Response("ok");
    if (url.pathname === "/ready") return ready(env);
    const auth = await authorize(req, env);
    if (!auth.ok) return json({ error: "unauthorized" }, 401);
    // An owner ticket (ADR-105) is a narrow capability: it authorizes
    // POST /v1/do/invoke and the GET /v1/do/connect upgrade for its own shard;
    // every operator/lifecycle route needs the internal token.
    const ticketRoute = req.method === "POST" && url.pathname === "/v1/do/invoke"
      || req.method === "GET" && url.pathname === "/v1/do/connect";
    if (auth.ticket && !ticketRoute) {
      return json({ error: "forbidden", scope: "invoke_only" }, 403);
    }
    if (req.method === "GET" && url.pathname === "/v1/do/connect") return connect(req, env, url, auth.ticket);
    if (req.method === "GET" && url.pathname === "/v1/do/objects") return listObjects();
    if (req.method !== "POST") return new Response("not found", { status: 404 });
    switch (url.pathname) {
      case "/v1/do/invoke":
        return invoke(req, env, auth.ticket);
      case "/v1/do/abort":
        return abortFacet(req, env);
      case "/v1/do/delete":
        return deleteFacet(req, env);
      case "/v1/do/restart":
        return restartObjects(req, env);
      case "/v1/do/renew":
        return renewAll(env);
      case "/v1/do/drain":
        return drain(env);
      default:
        return new Response("not found", { status: 404 });
    }
  },
};

// indexObject mirrors one object into the durable bucket index (ADR-108). Only
// active when DO_OBJECT_INDEX=1. Failures never break the caller: the index is a
// cold-start accelerator, the runtime registry stays authoritative while up.
async function indexObject(env, o, remove) {
  if (env.DO_OBJECT_INDEX !== "1" || !env.CELL_URL) return;
  const base = env.CELL_URL.replace(/\/$/, "") + "/v1/internal/do/objects";
  try {
    if (remove) {
      await fetch(base + "?ns=" + encodeURIComponent(o.namespace) + "&worker=" + encodeURIComponent(o.worker) +
        "&class=" + encodeURIComponent(o.class) + "&shard=" + o.shard + "&name=" + encodeURIComponent(o.id), {
        method: "DELETE", headers: await internalHeaders(env.CELL_TOKEN),
      });
    } else {
      await fetch(base, {
        method: "POST",
        headers: { ...await internalHeaders(env.CELL_TOKEN), "content-type": "application/json" },
        body: JSON.stringify({
          namespace: o.namespace, worker: o.worker, class: o.storage_class || o.class,
          shard: o.shard, name: o.id,
        }),
      });
    }
  } catch (e) { /* best effort */ }
}

function responseHeaders(res, tenant = false) {
  const headers = new Headers(res.headers);
  const hop = new Set(["connection", "keep-alive", "proxy-authenticate", "proxy-authorization", "te", "trailer", "transfer-encoding", "upgrade", "content-length"]);
  for (const token of (headers.get("connection") || "").split(",")) hop.add(token.trim().toLowerCase());
  for (const name of [...headers.keys()]) {
    if (hop.has(name.toLowerCase()) || (tenant && name.toLowerCase().startsWith("x-cellhive-"))) headers.delete(name);
  }
  return headers;
}
function emptyHTTPBody(status, method) { return method === "HEAD" || [204, 205, 304].includes(status); }

// Relay the facet's body as a stream instead of buffering it through every
// sharding hop. Empty responses still need the upstream stream cancelled so the
// facet can release it.
function relayResponse(res, method, tenant = false) {
  let body = res.body || null;
  if (emptyHTTPBody(res.status, method) || !body) {
    try {
      const pending = body && body.cancel();
      if (pending && typeof pending.catch === "function") pending.catch(() => {});
    } catch (e) { /* already consumed */ }
    body = null;
  }
  return new Response(body, { status: res.status, headers: responseHeaders(res, tenant) });
}

// The invoke wire is JSON, so its size must be bounded before parsing; ordinary
// fetch response bodies are streams and are not capped here.
async function readBoundedText(req, max) {
  let text = "";
  if (!req.body || typeof req.body.getReader !== "function") {
    text = await req.text();
    return new TextEncoder().encode(text).byteLength > max ? { tooLarge: true } : { text };
  }
  const reader = req.body.getReader();
  const decoder = new TextDecoder();
  let bytes = 0;
  try {
    for (;;) {
      const part = await reader.read();
      if (part.done) break;
      bytes += part.value.byteLength;
      if (bytes > max) {
        try { await reader.cancel(); } catch (e) { /* already closed */ }
        return { tooLarge: true };
      }
      text += decoder.decode(part.value, { stream: true });
    }
    text += decoder.decode();
    return { text };
  } catch (error) {
    try { await reader.cancel(); } catch (e) { /* already closed */ }
    return { error };
  }
}

async function readEnvelope(req, max = MAX_DO_ENVELOPE_BYTES) {
  const declared = Number(req.headers.get("content-length"));
  if (Number.isFinite(declared) && declared > max) {
    try { const pending = req.body && req.body.cancel(); if (pending && pending.catch) pending.catch(() => {}); } catch (e) { /* closed */ }
    return { tooLarge: true };
  }
  const read = await readBoundedText(req, max);
  if (read.tooLarge) return { tooLarge: true };
  if (read.error) return { error: read.error };
  try { return { value: JSON.parse(read.text) }; } catch (error) { return { error }; }
}

function tooLargeResponse(max) {
  return json({ error: "body_too_large", message: "invoke envelope exceeds " + max + " bytes" }, 413);
}

function ticketSpec(ticket, spec) {
  try {
    const fixed = JSON.parse(ticket.execution);
    if (!fixed || typeof fixed.class !== "string" || !fixed.class || typeof fixed.bundle_sha !== "string" || !fixed.bundle_sha ||
        typeof fixed.storage_id !== "string" || !Number.isSafeInteger(fixed.version) || fixed.version < 0 ||
        !Object.hasOwn(fixed, "limits") || Object.keys(fixed).some(k => !["class", "bundle_sha", "storage_id", "version", "limits"].includes(k))) return false;
    if (spec.class !== fixed.class || spec.bundle_sha !== fixed.bundle_sha || (spec.storage_id || "") !== fixed.storage_id ||
        ![fixed.version, String(fixed.version), ...(fixed.version === 0 ? [undefined, null, ""] : [])].includes(spec.version) || ![undefined, "", "fetch", "rpc"].includes(spec.kind) ||
        spec.compat_flags !== undefined || spec.compat_date !== undefined) return false;
    spec.limits = fixed.limits;
    spec.version = fixed.version;
    return true;
  } catch { return false; }
}

// Match native host/capture identity to the independently fenced class shard.
function hostIdentity(spec, shard) {
  return `${spec.storage_id || `${spec.namespace}/${spec.worker}`}/${spec.storage_class || spec.class}/shard${shard}`;
}

async function invoke(req, env, ticket) {
  if (draining) return json({ error: "draining" }, 503);
  const envelope = await readEnvelope(req);
  if (envelope.tooLarge) return tooLargeResponse(MAX_DO_ENVELOPE_BYTES);
  if (envelope.error) return json({ error: "bad_json", message: String(envelope.error) }, 400);
  const spec = envelope.value;
  const { namespace, worker, class: cls, id, bundle_sha } = spec;
  if (!namespace || !worker || !cls || !id || !bundle_sha) {
    return json({ error: "bad_request", message: "namespace, worker, class, id, bundle_sha are required" }, 400);
  }
  const shard = fnv1a(`${namespace}/${worker}/${spec.storage_class || cls}/${id}`) % SHARD_COUNT;
  // Validate the narrow ticket before publishing any object index side effect.
  if (ticket && (!ticketSpec(ticket, spec) || ticket.ns !== namespace || ticket.worker !== worker ||
      ticket.storage_class !== (spec.storage_class || cls) || ticket.shard !== shard)) {
    return json({ error: "forbidden", scope: "ticket_mismatch" }, 403);
  }
  const indexKey = `${spec.storage_id || `${namespace}/${worker}`}/${spec.storage_class || cls}/${shard}/${id}`;
  // The registry LRU bounds itself; the durable index (/v1/internal/do/objects)
  // remains the authority for cold enumeration.
  const firstSight = !seen.has(indexKey);
  seen.set(indexKey, {
    namespace, worker, class: cls, storage_class: spec.storage_class || cls,
    storage_id: spec.storage_id || "", shard, id,
  });
  if (firstSight) {
    await indexObject(env, { namespace, worker, class: cls, storage_class: spec.storage_class || cls, shard, id }, false);
  }
  // Lease/hint identity follows the storage identity (class alias), so an aliased
  // class cannot hold two leases for one storage (ADR-082/135).
  const storageClass = spec.storage_class || cls;
  const key = `${namespace}/${worker}/${storageClass}/shard${shard}`;
  const now = Date.now();

  // Owner hint (ADR-080): another task owns this shard; forward once (safe
  // pre-dispatch) instead of claiming.
  const hint = hints.get(key);
  if (hint && hint.expiry > now) return forward(env, hint.address, spec);
  if (hint) hints.delete(key);

  const ensured = await ensureClaim(env, spec, shard);
  if (ensured && ensured.forwardTo) {
    hints.set(key, { address: ensured.forwardTo, expiry: now + HINT_TTL_MS });
    return forward(env, ensured.forwardTo, spec);
  }
  if (ensured && ensured.resp) return ensured.resp; // fail closed (pre-dispatch)

  const hostIdName = hostIdentity(spec, shard);
  await reportRouterBinding(env, hostIdName, {
    host_id: hostIdName,
    storage_id: spec.storage_id || "",
    class: spec.storage_class || cls,
    namespace, worker,
  });
  const hostId = env.HOST.idFromName(hostIdName);
  const host = env.HOST.get(hostId);
  const dispatchedClaim = claims.get(key);
  inflight++;
  try {
    const res = await host.fetch("http://host/invoke", {
      redirect: "manual",
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ ...spec, shard, owner_node: env.NODE_ID,
        owner_epoch: dispatchedClaim?.epoch || 0 }),
    });
    // Dispatch finished; if we lost ownership during execution the outcome is
    // unknown to the caller (do not blindly replay) — ADR-080.
    const c = dispatchedClaim;
    if (c?.managed && c.expiryMs - Date.now() < GUARD_MS) {
      try {
        const current = await renewLease(env, c);
        if (claims.get(key) === c) c.expiryMs = current.expiry_ms;
      } catch (error) { forgetFailedClaim(key, c, error); }
    }
    if (!c || claims.get(key) !== c || c.expiryMs < Date.now()) {
      try {
        const pending = res.body && res.body.cancel();
        if (pending && typeof pending.catch === "function") pending.catch(() => {});
      } catch (e) { /* already consumed */ }
      return json({ error: "result_unknown", reason: "ownership_lost_after_dispatch" }, 409);
    }
    const out = relayResponse(res, spec.request?.method, false);
    // Preserve the tenant-response marker through the sharding wrapper so the
    // caller facade can return 4xx/5xx Durable Object responses.
    if (res.headers.get("x-cellhive-do-app") === "1") out.headers.set("x-cellhive-do-app", "1");
    // Tell upstreams that this runtime is the owner, so they can cache a hint
    // and skip the sharding router next time (ADR-103).
    if (env.ADVERTISE) out.headers.set("x-cellhive-do-owner", String(env.ADVERTISE));
    return out;
  } catch (e) {
    const budget = budgetErrorBody(e);
    if (budget) return json(budget, 500);
    return json({ error: "invoke_failed", message: String(e) }, 500);
  } finally {
    inflight--;
  }
}

// forward sends the invoke to the owner task; a transport failure after the
// request may have been applied is reported as result_unknown (ADR-080).
async function forward(env, address, spec) {
  try {
    const r = await fetch(ownerURL(address) + "/v1/do/invoke", {
      method: "POST",
      headers: { ...await internalHeaders(env.CELL_TOKEN), "content-type": "application/json" },
      body: JSON.stringify(spec), redirect: "manual",
    });
    const out = relayResponse(r, spec.request?.method, false);
    if (r.headers.get("x-cellhive-do-app") === "1") out.headers.set("x-cellhive-do-app", "1");
    const owner = r.headers.get("x-cellhive-do-owner");
    if (owner) out.headers.set("x-cellhive-do-owner", owner); // propagate the owner hint
    return out;
  } catch (e) {
    return json({ error: "result_unknown", reason: "forward_transport_failed" }, 409);
  }
}

async function restoreClaimedHost(env, spec, shard, claimed) {
  const base = env.GATE_URL || "";
  if (!base) return null;
  const hostId = hostIdentity(spec, shard);
  try {
    const deadline = Date.now() + 15000;
    let resetSent = false;
    for (;;) {
    const r = await fetch(base.replace(/\/$/, "") + "/internal/do/restore-host", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ host_id: hostId,
        owner_scope: `${spec.namespace}/__do__/${spec.worker}~${spec.storage_class || spec.class}~shard${shard}`,
        owner_node: env.NODE_ID, owner_epoch: claimed.epoch, lease_ttl_seconds: leaseTtlS(env) }),
    });
    if (r.status === 409) {
      const failure = await r.json();
      if (failure.error !== "host_reset_required") return "restore_409";
      if (!resetSent) {
        resetSent = true;
        const host = env.HOST.get(env.HOST.idFromName(hostId));
        try {
          await host.fetch("http://host/internal/reset-owner", {
            method: "POST", signal: AbortSignal.timeout(5000),
          });
        } catch { /* ctx.abort rejects; supervisor detach is the proof. */ }
      }
      if (Date.now() >= deadline) return "restore_detach_timeout";
      await new Promise(resolve => setTimeout(resolve, 25));
      continue;
    }
    if (!r.ok) return `restore_${r.status}`;
    const result = await r.json();
    if (result.lease) {
      const lease = result.lease;
      if (lease.node !== env.NODE_ID || lease.epoch !== claimed.epoch || lease.expiry_ms <= Date.now()) return "restore_lease_mismatch";
      claimed.managed = true;
      claimed.expiryMs = lease.expiry_ms;
    }
    return null;
    }
  } catch (e) {
    return "restore_transport";
  }
}

// ensureClaim returns {forwardTo} when another task owns the shard (with an
// address to forward to), {resp} on other ownership failures, else null.
async function ensureClaim(env, spec, shard) {
  const storageClass = spec.storage_class || spec.class;
  const key = `${spec.namespace}/${spec.worker}/${storageClass}/shard${shard}`;
  const pending = pendingClaims.get(key);
  if (pending) return await pending;
  const now = Date.now();
  const c = claims.get(key);
  if (c && c.expiryMs - now < GUARD_MS) {
    try {
      const o = await renewLease(env, c);
      if (claims.get(key) !== c) return { resp: json({ error: "owner_unavailable", reason: "claim_changed" }, 503) };
      c.epoch = o.epoch;
      c.expiryMs = o.expiry_ms;
      return null;
    } catch {
      // Renew failed inside the guard. Do not dispatch on this lease: the
      // call can outlast the remaining expiry and then be reported as
      // result_unknown after the durable object has already run. Drop it
      // and claim again below. A concurrent request may already be claiming
      // the replacement; wait for that instead of treating the gap as ours.
      if (claims.get(key) === c) claims.delete(key);
      const replacing = pendingClaims.get(key);
      if (replacing) return await replacing;
    }
  } else if (c) {
    return null;
  }
  const raced = pendingClaims.get(key);
  if (raced) return await raced;
  {
    const task = (async () => {
    const r = await post(env, "/v1/internal/do/claim", {
      namespace: spec.namespace, worker: spec.worker, class: storageClass, shard,
      node: env.NODE_ID, advertise: env.ADVERTISE, ttl_seconds: leaseTtlS(env),
    });
    if (r.status === 409) {
      let address = "";
      try {
        address = (await r.json()).address || "";
      } catch (e) {
        /* no address */
      }
      if (address) return { forwardTo: address };
      return { resp: json({ error: "owner_unavailable", reason: "owner_live" }, 409) };
    }
    if (!r.ok) return { resp: json({ error: "owner_unavailable", reason: "claim_" + r.status }, 503) };
    const o = await r.json();
    const claimed = { epoch: o.epoch, expiryMs: o.expiry_ms,
      spec: { namespace: spec.namespace, worker: spec.worker, class: storageClass }, shard };
    claims.set(key, claimed); // renewAll keeps this lease alive during a slow restore
    const restoreError = await restoreClaimedHost(env, spec, shard, claimed);
    if (restoreError) {
      if (claims.get(key) === claimed) claims.delete(key);
      await post(env, "/v1/internal/do/release", {
        namespace: spec.namespace, worker: spec.worker, class: storageClass, shard,
        node: env.NODE_ID, epoch: o.epoch,
      });
      return { resp: json({ error: "owner_unavailable", reason: restoreError }, 503) };
    }
    if (claims.get(key) !== claimed || claimed.expiryMs <= Date.now()) {
      return { resp: json({ error: "owner_unavailable", reason: "ownership_lost_during_restore" }, 503) };
    }
    return null;
    })();
    pendingClaims.set(key, task);
    try { return await task; }
    finally { if (pendingClaims.get(key) === task) pendingClaims.delete(key); }
  }
}

// connect upgrades a WebSocket and hands it to the tenant DO as-is (ADR-080).
// Owner-elsewhere is not forwarded yet (documented); restart/abort closes 1012.
async function connect(req, env, url, ticket) {
  if (draining) return json({ error: "draining" }, 503);
  const q = url.searchParams;
  // Same identity inputs as /v1/do/invoke: a class alias (storage_class), the
  // stable storage_id and the version must resolve to the same facet/host actor
  // as an invoke, otherwise a WebSocket lands on a different facet (ADR-134
  // follow-up).
  const spec = {
    namespace: q.get("namespace"), worker: q.get("worker"), class: q.get("class"),
    id: q.get("id"), bundle_sha: q.get("bundle_sha"),
    storage_id: q.get("storage_id") || "",
    storage_class: q.get("storage_class") || "",
    version: q.get("version") ?? undefined,
  };
  if (!spec.namespace || !spec.worker || !spec.class || !spec.id || !spec.bundle_sha) {
    return json({ error: "bad_request", message: "namespace, worker, class, id, bundle_sha are required" }, 400);
  }
  const shard = fnv1a(`${spec.namespace}/${spec.worker}/${spec.storage_class || spec.class}/${spec.id}`) % SHARD_COUNT;
  if (ticket) {
    const sc = spec.storage_class || spec.class;
    if (!ticketSpec(ticket, spec) || ticket.ns !== spec.namespace || ticket.worker !== spec.worker ||
        (ticket.storage_class || "") !== sc || ticket.shard !== shard) {
      return json({ error: "forbidden", scope: "ticket_mismatch" }, 403);
    }
  }
  const indexKey = `${spec.storage_id || `${spec.namespace}/${spec.worker}`}/${spec.storage_class || spec.class}/${shard}/${spec.id}`;
  const firstSight = !seen.has(indexKey);
  seen.set(indexKey, {
    namespace: spec.namespace, worker: spec.worker, class: spec.class,
    storage_class: spec.storage_class || spec.class, storage_id: spec.storage_id || "", shard, id: spec.id,
  });
  if (firstSight) {
    await indexObject(env, { namespace: spec.namespace, worker: spec.worker, class: spec.class, storage_class: spec.storage_class || spec.class, shard, id: spec.id }, false);
  }
  const key = `${spec.namespace}/${spec.worker}/${spec.storage_class || spec.class}/shard${shard}`;
  const hint = hints.get(key);
  if (hint && hint.expiry > Date.now()) return proxyConnect(env, hint.address, req, url);
  const ensured = await ensureClaim(env, spec, shard);
  if (ensured && ensured.forwardTo) return proxyConnect(env, ensured.forwardTo, req, url);
  if (ensured && ensured.resp) return ensured.resp;
  await reportRouterBinding(env, hostIdentity(spec, shard), {
    host_id: hostIdentity(spec, shard),
    storage_id: spec.storage_id || "",
    class: spec.storage_class || spec.class,
    namespace: spec.namespace, worker: spec.worker,
  });
  wsNet += 1;
  const host = env.HOST.get(env.HOST.idFromName(hostIdentity(spec, shard)));
  // Host runs in a separate actor context; carry the verified claim just as
  // invoke does. Never trust owner fields supplied in the incoming URL.
  const dispatchedClaim = claims.get(key);
  const hostURL = new URL(req.url);
  hostURL.searchParams.set("shard", String(shard));
  hostURL.searchParams.set("owner_node", env.NODE_ID);
  hostURL.searchParams.set("owner_epoch", String(dispatchedClaim?.epoch || 0));
  return host.fetch(new Request(hostURL, req)); // preserve the Upgrade
}

// buildFacetEnv materializes the worker's bindings as props-bound entrypoint
// stubs (ADR-090) plus vars, so the tenant DO's env is complete natively.
// platformConsts renders only non-secret binding-name metadata. Platform
// URLs/tokens remain in the trusted host and never enter dynamic WorkerCode.
function platformConsts(spec) {
  const names = (kind) => Object.entries(spec || {}).filter(([, b]) => b && b.kind === kind).map(([n]) => n);
  const imagesNames = names("images");
  const images = imagesNames.length ? `, imagesBindings: ${JSON.stringify(imagesNames)}` : "";
  return `;const __cellhivePlatform = Object.freeze({ tracedBindings: ${JSON.stringify(Object.entries(spec || {}).filter(([, s]) => s.kind !== "hyperdrive").map(([name]) => name))}, kvBindings: ${JSON.stringify(names("kv"))}, d1Bindings: ${JSON.stringify(names("d1"))}, r2Bindings: ${JSON.stringify(names("r2"))}${images}, doBindings: ${JSON.stringify(names("do"))} });\n`;
}

function buildFacetEnv(ctx, hostEnv, bs, spec) {
  const env = {};
  for (const [name, val] of Object.entries(bs.vars || {})) env[name] = val;
  const facades = {};
  const r2names = [];
  for (const [name, spec] of Object.entries(bs.bindings || {})) {
    const stub = bindingStub(ctx, spec);
    if (stub !== undefined) {
      env[name] = stub;
      if (spec && spec.kind === "r2") r2names.push(name);
    } else facades[name] = spec; // DO/Workflow: local facades via bindings-wrapper
  }
  if (Object.keys(facades).length > 0) {
    console.error("cellhive: binding kinds without a platform stub:", Object.keys(facades).join(","));
  }
  // Facade metadata and binding-name lists travel in the wrapper module scope
  // (platformConsts), not the facet env.
  return env;
}

// This narrow per-object capability never exposes the cell-agent URL/token to
// tenant code. It only publishes alarms for the identity chosen by the host.
export class AlarmScheduler extends WorkerEntrypoint {
  async prepare(dueMs, alarmId) {
    if (!Number.isFinite(dueMs) || typeof alarmId !== "string" || !alarmId) throw new TypeError("invalid alarm");
    await reportAlarm(this.env, this.ctx.props, dueMs, alarmId);
  }
}

// proxyConnect forwards an upgraded WebSocket to the owning do-runtime and pipes
// frames both ways (ADR-084). No resume: a peer/migration close propagates its
// code (e.g. 1012) so the client reconnects per ADR-032/080.
async function proxyConnect(env, address, req, url) {
  let upstream;
  try {
    const target = new URL("/v1/do/connect", ownerURL(address));
    target.search = url.search;
    // Forward the tenant's request headers (cookies, authorization, WebSocket
    // subprotocols, ...) across nodes, but never copy platform credentials
    // from the inbound proxy request. The internal token authenticates this
    // hop; Host.fetch strips x-cellhive-* before the tenant facet sees it.
    const headers = new Headers();
    for (const [k, v] of req.headers) {
      const lk = k.toLowerCase();
      if (lk === "host" || lk.startsWith("x-cellhive-")) continue;
      headers.set(k, v);
    }
    const appAuthorization = req.headers.get("x-cellhive-app-authorization");
    if (appAuthorization !== null) headers.set("x-cellhive-app-authorization", appAuthorization);
    const appPath = req.headers.get("x-cellhive-do-request-path");
    if (appPath !== null) headers.set("x-cellhive-do-request-path", appPath);
    headers.set("authorization", (await internalHeaders(env.CELL_TOKEN)).authorization);
    headers.set("Upgrade", req.headers.get("Upgrade") || "websocket");
    headers.set("Connection", "Upgrade");
    upstream = await fetch(target.toString(), { headers });
  } catch (e) {
    return json({ error: "owner_unavailable", reason: "forward_transport_failed" }, 502);
  }
  const peer = upstream.webSocket;
  if (!peer) return json({ error: "owner_unavailable", reason: "owner_no_socket_" + upstream.status }, 502);
  const pair = new WebSocketPair();
  const [client, server] = Object.values(pair);
  server.accept();
  peer.accept();
  wsNet += 1;
  server.addEventListener("close", () => { wsNet -= 1; });
  server.addEventListener("message", (e) => {
    try { peer.send(e.data); } catch (_) { /* peer gone */ }
  });
  peer.addEventListener("message", (e) => {
    try { server.send(e.data); } catch (_) { /* client gone */ }
  });
  const relayClose = (from, to) => (e) => {
    try { to.close(e.code, e.reason); } catch (_) { /* already closed */ }
  };
  server.addEventListener("close", relayClose(server, peer));
  peer.addEventListener("close", relayClose(peer, server));
  server.addEventListener("error", () => { try { peer.close(1011); } catch (_) {} });
  peer.addEventListener("error", () => { try { server.close(1011); } catch (_) {} });
  return new Response(null, { status: 101, webSocket: client });
}

// abortFacet stops a facet (closing its WebSocket with 1012); used on restart or
// ownership loss — never facets.delete(), so SQLite is preserved (ADR-078/080).
async function abortFacet(req, env) {
  let spec;
  try {
    spec = await req.json();
  } catch (e) {
    return json({ error: "bad_json" }, 400);
  }
  const shard = typeof spec.shard === "number"
    ? spec.shard
    : fnv1a(`${spec.namespace}/${spec.worker}/${spec.storage_class || spec.class}/${spec.id}`) % SHARD_COUNT;
  const host = env.HOST.get(env.HOST.idFromName(hostIdentity(spec, shard)));
  const result = await host.fetch("http://host/v1/do/abort", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify(spec), // include class so the host can find the facet
  });
  if (!result.ok) return result;
  return json({ aborted: true });
}

// listObjects returns this runtime's seen objects (registry, ADR-082).
async function listObjects() {
  return json({ objects: [...seen.values()] });
}

// deleteFacet physically deletes an object's facet storage (ADR-082). This is
// the only path that uses facets.delete() (normal restart uses abort()).
async function deleteFacet(req, env) {
  let spec;
  try {
    spec = await req.json();
  } catch (e) {
    return json({ error: "bad_json" }, 400);
  }
  if (!spec.id || !(spec.class || spec.storage_class)) {
    return json({ error: "bad_request" }, 400);
  }
  const shard = typeof spec.shard === "number"
    ? spec.shard
    : fnv1a(`${spec.namespace}/${spec.worker}/${spec.storage_class || spec.class}/${spec.id}`) % SHARD_COUNT;
  const host = env.HOST.get(env.HOST.idFromName(hostIdentity(spec, shard)));
  const facetId = `${spec.storage_class || spec.class}/${spec.id}`;
  await host.fetch("http://host/v1/do/delete", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ facet_id: facetId }),
  });
  const key = `${spec.storage_id || `${spec.namespace}/${spec.worker}`}/${spec.storage_class || spec.class}/${shard}/${spec.id}`;
  seen.delete(key);
  await indexObject(env, { namespace: spec.namespace, worker: spec.worker, class: spec.class, storage_class: spec.storage_class || spec.class, shard, id: spec.id }, true);
  return json({ deleted: true });
}

// restartObjects eagerly aborts every seen facet for a storage id (ADR-082);
// the next dispatch rebuilds from the active bundle. Default is lazy restart.
async function restartObjects(req, env) {
  let spec;
  try {
    spec = await req.json();
  } catch (e) {
    return json({ error: "bad_json" }, 400);
  }
  let restarted = 0;
  for (const o of [...seen.values()]) {
    const key = o.storage_id || `${o.namespace}/${o.worker}`;
    if (spec.storage_id && key !== spec.storage_id) continue;
    const host = env.HOST.get(env.HOST.idFromName(hostIdentity(o, o.shard)));
    await host.fetch("http://host/v1/do/abort", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ class: o.storage_class, storage_class: o.storage_class, id: o.id }),
    });
    restarted++;
  }
  return json({ restarted });
}

// Bound both fetch and body consumption. One dead connection must not wedge
// the only renewal loop (or pre-dispatch guard) indefinitely.
async function renewLease(env, c) {
  const controller = new AbortController();
  let timer;
  const timeout = new Promise((_, reject) => {
    timer = setTimeout(() => { controller.abort(); reject(Object.assign(new Error("renew timeout"), { leaseTransient: true })); }, 2000);
  });
  try {
    return await Promise.race([(async () => {
      let r;
      try { r = c.managed ? await fetch(String(env.GATE_URL).replace(/\/$/, "") + "/internal/do/lease", {
        method: "POST", signal: controller.signal, headers: { "content-type": "application/json" },
        body: JSON.stringify({ scope: `${c.spec.namespace}/__do__/${c.spec.worker}~${c.spec.class}~shard${c.shard}`, node: env.NODE_ID, epoch: c.epoch }),
      }) : await post(env, "/v1/internal/do/renew", {
        namespace: c.spec.namespace, worker: c.spec.worker, class: c.spec.class, shard: c.shard,
        node: env.NODE_ID, epoch: c.epoch, ttl_seconds: leaseTtlS(env),
      }, controller.signal);
      } catch (error) { throw Object.assign(error, { leaseTransient: true }); }
      if (!r.ok) throw Object.assign(new Error("renew " + r.status), {
        leaseTransient: r.status === 408 || r.status === 429 || (r.status >= 500 && r.status <= 599),
      });
      const state = await r.json();
      if (state.epoch !== c.epoch || (c.managed && state.node !== env.NODE_ID) || state.expiry_ms <= Date.now()) throw new Error("renew identity/expiry mismatch");
      return state;
    })(), timeout]);
  } finally { clearTimeout(timer); }
}

function forgetFailedClaim(key, c, error) {
  if (claims.get(key) !== c) return false;
  if (error?.leaseTransient && c.expiryMs > Date.now()) return false;
  claims.delete(key);
  return true;
}

async function renewAll(env) {
  let renewed = 0;
  let lost = 0;
  for (const [key, c] of [...claims.entries()]) {
    try {
      const o = await renewLease(env, c);
      if (claims.get(key) !== c) continue;
      c.epoch = o.epoch;
      c.expiryMs = o.expiry_ms;
      renewed++;
    } catch (e) {
      // A delayed renewal must never remove a newer claim of the same scope.
      if (forgetFailedClaim(key, c, e)) lost++;
    }
  }
  return json({ renewed, lost });
}

async function drain(env) {
  draining = true;
  const deadline = Date.now() + DRAIN_WAIT_MS;
  while (inflight > 0 && Date.now() < deadline) {
    await new Promise((r) => setTimeout(r, 50));
  }
  let released = 0;
  for (const c of claims.values()) {
    if (c.managed) {
      const stopped = await fetch(String(env.GATE_URL).replace(/\/$/, "") + "/internal/do/lease", {
        method: "POST", headers: { "content-type": "application/json" },
        body: JSON.stringify({ scope: `${c.spec.namespace}/__do__/${c.spec.worker}~${c.spec.class}~shard${c.shard}`, node: env.NODE_ID, epoch: c.epoch, forget: true }),
      });
      if (!stopped.ok) throw new Error("stop independent renewal failed");
    }
    const r = await post(env, "/v1/internal/do/release", {
      namespace: c.spec.namespace, worker: c.spec.worker, class: c.spec.class, shard: c.shard,
      node: env.NODE_ID, epoch: c.epoch,
    });
    if (r.ok) released++;
  }
  claims.clear();
  return json({ drained: true, released, inflight });
}

// RPC dispatch (ADR-162): the host receives a tagged JSON envelope
// {method, args} and calls the tenant method on the facet stub with native
// workerd JSRPC (the same mechanism as the platform __ch* methods). The result
// is tagged back onto the JSON wire.
function errMessage(e) {
  if (e && typeof e.message === "string" && e.message) return e.message;
  return String(e);
}

function rpcErrorResponse(status, code, message, err) {
  const body = { error: code, message };
  if (err && err.name) body.name = String(err.name);
  if (err && typeof err.stack === "string") body.stack = err.stack;
  return new Response(JSON.stringify(body), {
    status,
    headers: { "content-type": "application/json" },
  });
}

async function dispatchRPC(facet, rpc) {
  if (rpc === null || typeof rpc !== "object") {
    return rpcErrorResponse(400, "bad_request", "rpc must be an object with method and args");
  }
  const method = typeof rpc.method === "string" ? rpc.method : "";
  if (!method) return rpcErrorResponse(400, "bad_request", "rpc.method is required");
  if (!RPC_METHOD_RE.test(method) || method.startsWith("__ch")) {
    return rpcErrorResponse(400, "do_rpc_invalid_method", "rpc.method is not a valid method name");
  }
  if (RPC_RESERVED_METHODS.has(method)) {
    return rpcErrorResponse(400, "do_rpc_reserved_method", "rpc.method is reserved");
  }
  if (encodedSize(rpc.args) > MAX_RPC_BYTES) {
    return rpcErrorResponse(413, "do_rpc_args_too_large",
      "RPC arguments exceed " + MAX_RPC_BYTES + " bytes");
  }
  let args;
  try {
    args = decode(rpc.args);
  } catch (e) {
    return rpcErrorResponse(400, e && e.code ? e.code : "do_rpc_unsupported_value", errMessage(e));
  }
  if (!Array.isArray(args)) args = [args];
  let result;
  try {
    // Call via the stub so workerd's native JSRPC handles structured clone.
    // (Do not use Function.prototype.apply: it makes the facet stub appear as
    // an argument and fails with "Stubs ... are not serializable".)
    result = await facet[method](...args);
  } catch (e) {
    // A DO stub answers any property, so the missing-method error surfaces
    // here: map workerd's "does not implement the method" to 404.
    const msg = errMessage(e);
    if (/does not implement the method|is not a function|method not found/i.test(msg)) {
      return rpcErrorResponse(404, "do_rpc_method_not_found",
        "Durable Object RPC method " + method + " was not found");
    }
    return rpcErrorResponse(500, "do_rpc_error", msg, e);
  }
  let encoded;
  try {
    encoded = await encodeRPC(result);
  } catch (e) {
    return rpcErrorResponse(500, e && e.code ? e.code : "do_rpc_result_invalid", errMessage(e));
  }
  if (encodedSize(encoded) > MAX_RPC_BYTES) {
    return rpcErrorResponse(413, "do_rpc_result_too_large",
      "RPC result exceeds " + MAX_RPC_BYTES + " bytes");
  }
  return Response.json({ ok: true, result: encoded });
}

// renderFacetModule builds the loaded worker's entry module. It re-exports the
// tenant module unchanged and, for each bound DO class, exports either the class
// itself (already extends DurableObject) or a platform wrapper that delegates
// fetch/alarm/webSocket* to a legacy instance. Detection uses the platform
// __chAlarmState method, present on every class extending cellhive-do.js.
const WRAP_SRC = `function __wrap(Inner) {
  const inners = new WeakMap();
  class Wrapped extends __Base {
    constructor(ctx, env) { super(ctx, env); inners.set(this, new Inner(ctx, env)); }
    __inner() { return inners.get(this); }
    fetch(r) { return runWithTrace({traceparent:r.headers.get("traceparent"),requestId:r.headers.get("x-request-id")}, () => { const i = this.__inner(); return typeof i.fetch === "function" ? runInvocation(() => i.fetch(r, this.env)) : super.fetch(r); }); }
    alarm(...a) { const i = this.__inner(); return typeof i.alarm === "function" ? runInvocation(() => i.alarm(...a)) : super.alarm(...a); }
    webSocketMessage(...a) { const i = this.__inner(); return typeof i.webSocketMessage === "function" ? runInvocation(() => i.webSocketMessage(...a)) : super.webSocketMessage(...a); }
    webSocketClose(...a) { const i = this.__inner(); return typeof i.webSocketClose === "function" ? runInvocation(() => i.webSocketClose(...a)) : super.webSocketClose(...a); }
    webSocketError(...a) { const i = this.__inner(); return typeof i.webSocketError === "function" ? runInvocation(() => i.webSocketError(...a)) : super.webSocketError(...a); }
  }
  for (const name of Object.getOwnPropertyNames(Inner.prototype)) {
    if (name === "constructor" || name === "fetch" || name === "alarm" || name.startsWith("webSocket") || name.startsWith("__ch")) continue;
    if (typeof Inner.prototype[name] !== "function") continue;
    Object.defineProperty(Wrapped.prototype, name, { configurable: true, writable: true, value: function(...args) {
      return runInvocation(() => this.__inner()[name](...args));
    }});
  }
  return Wrapped;
}`;

// This entrypoint runs inside the dynamically loaded Worker.  abortIsolate
// must be invoked from that isolate; calling facets.abort() from the static
// host only terminates the native DO instance and leaves the loader isolate
// cached by workerd.
const LIFECYCLE_SRC = `
import { WorkerEntrypoint, abortIsolate } from "cloudflare:workers";
export class CellHiveLifecycle extends WorkerEntrypoint {
  retire() { abortIsolate("cellhive: retired"); }
}
`;

function renderFacetModule(classes) {
  const names = (classes || []).filter((c) => /^[A-Za-z_$][A-Za-z0-9_$]*$/.test(c));
  if (!names.length) return "";
  const aliases = names.map((_, i) => `__i${i}`);
  const decl = `const [${aliases.join(", ")}] = [${names.map((n) => `__tenant[${JSON.stringify(n)}]`).join(", ")}];`;
  const picks = names
    .map((n, i) => `const __E${i} = __pick(__i${i});\nexport { __E${i} as ${n} };`)
    .join("\n");
  return [
    'import "bindings-wrapper.js";',
    'import { runInvocation } from "__cellhive-quota.js";',
    'import { runWithTrace } from "facades.js";',
    'import { DurableObject as __Base } from "cellhive-do.js";',
    'import * as __tenant from "tenant.js";',
    'export * from "tenant.js";',
    decl,
    // A DO binding may point at a class that is not exported by this bundle
    // (for example while a migration is being rolled out). Keep the module
    // loadable; the bound class will fail closed only if actually invoked.
    'function __pick(I) { return __wrap(I === undefined ? class extends __Base {} : I); }',
    WRAP_SRC,
    picks,
  ].join("\n") + "\n";
}

// tenantRequest removes platform-only headers before a request is handed to a
// tenant facet. The internal token and DO/scope tickets are host credentials;
// docs/security.md promises they never enter tenant code, and request.headers
// is tenant-visible.
function tenantRequest(req) {
  const headers = new Headers(req.headers);
  const path = headers.get("x-cellhive-do-request-path");
  const appAuthorization = headers.get("x-cellhive-app-authorization");
  headers.delete("authorization");
  if (appAuthorization !== null) headers.set("authorization", appAuthorization);
  for (const k of [...headers.keys()]) {
    if (k.toLowerCase().startsWith("x-cellhive-")) headers.delete(k);
  }
  const init = { method: req.method, headers };
  if (req.method !== "GET" && req.method !== "HEAD") {
    init.body = req.body;
    init.duplex = "half";
  }
  return new Request(path?.startsWith("/") ? "http://do" + path : req.url, init);
}

export class Host extends DurableObject {
  async fetch(req) {
    if (new URL(req.url).pathname === "/internal/reset-owner") {
      // Only the trusted router invokes this after supervisor admission closes.
      // Abort native facets before releasing their shared Worker references.
      for (const [id, loader] of this.#facetLoader) {
        try { this.ctx.facets.abort(id, new Error("owner superseded")); } catch {}
        releaseLoadedWorker(loader, this.#facetRef(id));
      }
      boundActors.delete(this.ctx.id.toString());
      this.ctx.abort("owner superseded");
      throw new Error("host abort returned");
    }
    await this.#sweepFacets();
    await this.#bind();
    const url = new URL(req.url);
    if (url.pathname === "/v1/do/connect") {
      const q = url.searchParams;
      // Mirror /v1/do/invoke's identity inputs (class alias, stable storage id,
      // version) so the facet matches the one an invoke would use.
      const spec = {
        namespace: q.get("namespace"), worker: q.get("worker"), class: q.get("class"),
        id: q.get("id"), bundle_sha: q.get("bundle_sha"),
        storage_id: q.get("storage_id") || "",
        storage_class: q.get("storage_class") || "",
        version: q.get("version") ?? undefined,
        shard: q.has("shard") ? Number(q.get("shard")) : undefined,
        owner_node: q.get("owner_node") || "",
        owner_epoch: Number(q.get("owner_epoch") || 0),
      };
      const facetId = `${spec.storage_class || spec.class}/${spec.id}`;
      this.#enterFacet(facetId);
      try {
        let facet;
        try {
          facet = await this.#facet(spec);
        } catch (e) {
          if (String(e && e.message) === "do_runtime_capacity") return json({ error: "do_runtime_capacity" }, 503);
          const body = budgetErrorBody(e);
          if (body) return json(body, 500);
          throw e;
        }
        const res = await facet.fetch(tenantRequest(req)); // 101 + webSocket preserved
        if (res && res.webSocket) {
          this.#addFacetSocket(facetId);
          const generation = this.#facetSocketGeneration.get(facetId);
          let removed = false;
          const done = () => {
            if (removed || generation !== (this.#facetSocketGeneration.get(facetId))) return;
            removed = true;
            this.#removeFacetSocket(facetId);
          };
          try {
            res.webSocket.addEventListener("close", done, { once: true });
            res.webSocket.addEventListener("error", done, { once: true });
          } catch (e) { /* socket already closed */ }
        }
        return res;
      } finally {
        this.#leaveFacet(facetId);
      }
    }
    if (url.pathname === "/v1/do/abort") {
      const spec = await req.json();
      const facetId = `${spec.storage_class || spec.class}/${spec.id}`;
      // Close resident sockets gracefully (1012) using the existing facet stub;
      // no rebuild, so no bundle_sha is needed here.
      const facet = this.#facets.get(facetId);
      if (facet && (this.#facetSockets.get(facetId) || 0) > 0) {
        try {
          const closed = await facet.__chCloseAll(1012);
          wsNet -= Number(closed) || 0;
        } catch (e) {
          /* already gone */
        }
        await new Promise((r) => setTimeout(r, 50));
      }
      this.#facetVersion.delete(facetId);
      await this.#retireFacet(facetId, "owner changed");
      try {
        this.ctx.facets.abort(facetId, new Error("owner changed"));
      } catch (e) {
        /* not resident */
      }
      return new Response("ok");
    }
    if (url.pathname === "/v1/do/delete") {
      const spec = await req.json();
      const facetId = spec.facet_id;
      this.#facetVersion.delete(facetId);
      await this.#retireFacet(facetId, "object deleted");
      try {
        this.ctx.facets.delete(facetId);
      } catch (e) {
        /* not resident */
      }
      return new Response("ok");
    }
    const spec = await req.json();
    const facetId = `${spec.storage_class || spec.class}/${spec.id}`;
    this.#enterFacet(facetId);
    try {
    let facet;
    try {
      facet = await this.#facet(spec);
    } catch (e) {
      if (String(e && e.message) === "do_runtime_capacity") return json({ error: "do_runtime_capacity" }, 503);
      const body = budgetErrorBody(e);
      if (body) return json(body, 500);
      throw e;
    }
    const span = startSpan("do.invoke", {
      kind: "server",
      "cellhive.namespace": spec.namespace,
      "cellhive.worker": spec.worker,
      "cellhive.class": spec.class,
      "cellhive.do_kind": spec.kind || "fetch",
    }, null, spec.traceparent);
    let res;
    if (spec.kind === "alarm") {
      try {
        const r = await facet.__chRunAlarm({ dueMs: spec.alarm_due_ms, alarmId: spec.alarm_id });
        doStats.alarmsOk++;
        res = new Response(typeof r === "string" ? r : "");
      } catch (e) {
        doStats.alarmsError++;
        res = json({ error: "alarm_failed", message: String((e && e.message) || e) }, 500);
      }
    } else if (spec.kind === "rpc") {
      res = await dispatchRPC(facet, spec.rpc);
    } else {
      const init = spec.request || {};
      // W3C trace context: carry the caller's traceparent into the tenant DO's
      // request (and therefore into its facade calls, which read the request
      // header via the wrapper) — ADR-146.
      const hdrs = Object.assign({}, init.headers || {});
      if (spec.traceparent && !hdrs["traceparent"]) hdrs["traceparent"] = spec.traceparent;
      const doReq = new Request("http://do" + (init.path || "/"), {
        redirect: "manual",
        method: init.method || "GET",
        headers: hdrs,
        body: init.body_base64 !== undefined ? Uint8Array.from(atob(init.body_base64), ch => ch.charCodeAt(0)) : init.body,
      });
      res = await facet.fetch(doReq);
    }
    // Report the (possibly changed) alarm so the platform scheduler can deliver.
    const state = await facet.__chAlarmState();
    // Generation-bearing alarms were durably pre-published by setAlarm(). Do
    // not replace/recreate their timers after execution. Legacy numeric alarms
    // are still mirrored while old objects migrate lazily.
    if (!state.alarmId) await reportAlarm(this.env, spec, state.dueMs);
    this.ctx.waitUntil(reportDoStats(this.env));
    // Output gate (ADR-083): do not ack until the supervisor has captured and
    // proven durability; unknown => result_unknown (do not silently ack).
    const gate = await gateSync(this.env, span, this.ctx.id.name, this.ctx.id.toString(), spec);
    if (gate) {
      try {
        const pending = res.body && res.body.cancel();
        if (pending && typeof pending.catch === "function") pending.catch(() => {});
      } catch (e) { /* already consumed */ }
      endSpan(span, { code: 2, message: "gate_failed" });
      this.ctx.waitUntil(flushSpans(this.env));
      return gate;
    }
    endSpan(span, { code: res.status >= 500 ? 2 : 0 });
    this.ctx.waitUntil(flushSpans(this.env));
    const out = relayResponse(res, spec.request?.method, true);
    // Mark a tenant-produced response so the caller facade returns its status
    // rather than treating every non-2xx as a transport failure: Cloudflare's
    // DurableObjectStub.fetch() resolves with the object's Response (4xx/5xx
    // included). Platform error envelopes do not carry this header.
    out.headers.set("x-cellhive-do-app", "1");
    return out;
    } finally {
      this.#leaveFacet(facetId);
    }
  }

  #touchFacet(id) {
    this.#facetLastUsed.set(id, Date.now());
    this.#scheduleFacetSweep();
  }
  #enterFacet(id) {
    this.#facetActive.set(id, (this.#facetActive.get(id) || 0) + 1);
    this.#activeFacets++;
    this.#touchFacet(id);
  }
  #leaveFacet(id) {
    const n = (this.#facetActive.get(id) || 0) - 1;
    if (n > 0) this.#facetActive.set(id, n); else this.#facetActive.delete(id);
    this.#activeFacets = Math.max(0, this.#activeFacets - 1);
    if (this.#facetLastUsed.has(id)) this.#touchFacet(id);
  }
  #addFacetSocket(id) {
    if (!this.#facetSocketGeneration.has(id)) this.#facetSocketGeneration.set(id, {});
    this.#facetSockets.set(id, (this.#facetSockets.get(id) || 0) + 1);
    this.#touchFacet(id);
  }
  #removeFacetSocket(id) {
    const n = (this.#facetSockets.get(id) || 0) - 1;
    if (n > 0) this.#facetSockets.set(id, n); else this.#facetSockets.delete(id);
    if (this.#facetLastUsed.has(id)) this.#touchFacet(id);
  }
  #forgetFacet(id) {
    this.#facets.delete(id);
    this.#facetLastUsed.delete(id);
    // Waiting replacement requests still own their active counters.
    this.#facetSockets.delete(id);
    this.#facetSocketGeneration.delete(id);
    const loaderId = this.#facetLoader.get(id);
    if (loaderId) {
      releaseLoadedWorker(loaderId, this.#facetRef(id));
      this.#facetLoader.delete(id);
    }
  }
  #facetRef(id) { return `${this.ctx.id.toString()}/${id}`; }
  async #sweepFacets(force = false) {
    const now = Date.now();
    if (!force && now - this.#lastSweep < FACET_SWEEP_MS) return;
    this.#lastSweep = now;
    for (const [id, at] of [...this.#facetLastUsed]) {
      if (!force && now - at <= FACET_IDLE_MS) continue;
      if ((this.#facetActive.get(id) || 0) > 0 || (this.#facetSockets.get(id) || 0) > 0) continue;
      try { await this.#retireFacet(id, "facet idle"); } catch { /* retain closed admission for retry */ }
    }
  }
  async #pagingRequest(operation, admission, timeoutMs = 5000) {
    const base = this.env.PAGING_LIFECYCLE === "true" ? this.env.GATE_URL || "" : "";
    if (!base) return operation === "admit" ? { activation: "" } : { retired: true };
    const r = await fetch(base.replace(/\/$/, "") + "/internal/do/paging/" + operation, {
      method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(admission),
      signal: AbortSignal.timeout(Math.max(1, timeoutMs)),
    });
    if (!r.ok) {
      let reason = "";
      try { reason = (await r.text()).slice(0, 1024); } catch {}
      console.error(JSON.stringify({ event: "do_paging_lifecycle_failed", operation, status: r.status, reason }));
      throw new Error("do_runtime_capacity");
    }
    return r.json();
  }
  async #admitFacet(id, spec) {
    if (this.#facetAdmission.has(id)) return;
    const pending = this.#facetAdmitting.get(id);
    if (pending) return pending;
    // A native facet constructor retains this exact admission object across
    // awaits. Concurrent requests must not replace it with another response.
    const work = this.#openFacetAdmission(id, spec);
    this.#facetAdmitting.set(id, work);
    try { await work; }
    finally { if (this.#facetAdmitting.get(id) === work) this.#facetAdmitting.delete(id); }
  }
  async #openFacetAdmission(id, spec) {
    const shard = spec.shard ?? Number(String(this.ctx.id.name || "").match(/shard([0-9]+)$/)?.[1] || 0);
    const storageClass = spec.storage_class || spec.class;
    const localClaim = claims.get(`${spec.namespace}/${spec.worker}/${storageClass}/shard${shard}`);
    const admission = {
      host_hash: this.ctx.id.toString(), facet_id: id,
      namespace: spec.namespace, storage_id: spec.storage_id || `${spec.namespace}/${spec.worker}`,
      class: storageClass,
      owner_scope: `${spec.namespace}/__do__/${spec.worker}~${storageClass}~shard${shard}`,
      owner_node: spec.owner_node || this.env.NODE_ID || "",
      owner_epoch: spec.owner_epoch || localClaim?.epoch || 0,
    };
    let result;
    try { result = await this.#pagingRequest("admit", admission); }
    catch (error) { try { await this.#pagingRequest("retire", admission); } catch {} throw error; }
    if (this.env.PAGING_LIFECYCLE === "true" && !result.activation) throw new Error("do_runtime_capacity");
    this.#facetAdmission.set(id, { ...admission, activation: result.activation });
  }
  async #retireFacet(id, reason) {
    const prior = this.#facetRetiring.get(id);
    if (prior) return prior;
    const work = (async () => {
      this.#facetRetirementNeeded.add(id);
      // Explicit abort/delete can arrive while the first admit is in flight.
      // Do not declare retirement complete before that activation is known.
      const opening = this.#facetAdmitting.get(id);
      if (opening) { try { await opening; } catch {} }
      const admission = this.#facetAdmission.get(id);
      // Close supervisor admission before aborting the native facet. Its native
      // detach acknowledgment, not isolate RPC completion, proves file closure.
      let retired = !admission;
      const deadline = Date.now() + 5000;
      if (admission) { try { await this.#pagingRequest("retire", admission, deadline - Date.now()); retired = true; } catch {} }
      try { this.ctx.facets.abort(id, new Error(reason)); } catch { /* already absent */ }
      const loaderId = this.#facetLoader.get(id);
      if (loaderId) releaseLoadedWorker(loaderId, this.#facetRef(id));
      if (!retired) {
        for (let attempt = 0; attempt < 20 && Date.now() < deadline; attempt++) {
          try { await this.#pagingRequest("retire", admission, deadline - Date.now()); retired = true; break; } catch {}
          await new Promise((resolve) => setTimeout(resolve, 25));
        }
      }
      if (!retired) throw new Error("do_runtime_capacity");
      this.#forgetFacet(id);
      this.#facetVersion.delete(id);
      this.#facetAdmission.delete(id);
      this.#facetRetirementNeeded.delete(id);
    })();
    this.#facetRetiring.set(id, work);
    try { return await work; } finally { if (this.#facetRetiring.get(id) === work) this.#facetRetiring.delete(id); }
  }
  #scheduleFacetSweep() {
    if (FACET_SWEEP_MS <= 0 || this.#sweepTimer !== null || this.#facetLastUsed.size === 0) return;
    this.#sweepTimer = setTimeout(async () => {
      this.#sweepTimer = null;
      try { await this.#sweepFacets(); } finally { this.#scheduleFacetSweep(); }
    }, FACET_SWEEP_MS);
  }

  async #facet(spec) {
    const id = `${spec.storage_class || spec.class}/${spec.id}`;
    this.#facetPreparing.set(id, (this.#facetPreparing.get(id) || 0) + 1);
    try {
      const key = `${spec.version ?? ""}/${spec.bundle_sha}`;
      for (;;) {
        const pending = this.#facetBuilding.get(id);
        if (pending) {
          if (pending.key === key) return await pending.promise;
          try { await pending.promise; } catch { /* another build can retry */ }
          continue;
        }
        const promise = this.#prepareFacet(spec);
        const build = { key, promise };
        this.#facetBuilding.set(id, build);
        try { return await promise; }
        finally { if (this.#facetBuilding.get(id) === build) this.#facetBuilding.delete(id); }
      }
    } finally {
      const n = (this.#facetPreparing.get(id) || 0) - 1;
      if (n > 0) this.#facetPreparing.set(id, n); else this.#facetPreparing.delete(id);
    }
  }
  async #switchFacet(id) {
    const prior = this.#facetSwitching.get(id);
    if (prior) { await prior; return; }
    const task = (async () => {
      const deadline = Date.now() + 5000;
      // Incoming requests await this switch; only already executing requests
      // may delay retirement. Counting waiting requests would deadlock.
      while ((this.#facetActive.get(id) || 0) > (this.#facetPreparing.get(id) || 0)) {
        if (Date.now() >= deadline) throw new Error("do_runtime_capacity");
        await new Promise(resolve => setTimeout(resolve, 10));
      }
      const facet = this.#facets.get(id);
      if (facet && (this.#facetSockets.get(id) || 0) > 0) {
        const closed = await facet.__chCloseAll(1012);
        wsNet = Math.max(0, wsNet - (Number(closed) || 0));
      }
      await this.#retireFacet(id, "cellhive: version changed");
    })();
    this.#facetSwitching.set(id, task);
    try { await task; }
    finally { if (this.#facetSwitching.get(id) === task) this.#facetSwitching.delete(id); }
  }
  async #prepareFacet(spec) {
    const requestedFacet = `${spec.storage_class || spec.class}/${spec.id}`;
    const retiring = this.#facetRetiring.get(requestedFacet);
    if (retiring) await retiring;
    if (this.#facetRetirementNeeded.has(requestedFacet)) await this.#retireFacet(requestedFacet, "retirement retry");
    // Two identities: code is immutable per sha (bundles cache), while the
    // facet/isolate is keyed by (version, sha) so a binding/vars-only redeploy
    // refreshes the facet env instead of reusing the old one (ADR-127).
    const ver = spec.version !== undefined && spec.version !== null ? `${spec.version}-` : "";
    const buildKey = `${ver}${spec.bundle_sha}`;
    const loaderId = `${spec.namespace}/${spec.worker}@${buildKey}`;
    let bundle = this.#bundles.get(spec.bundle_sha);
    if (bundle === undefined) {
      bundle = await fetchBundle(this.env, spec.bundle_sha);
      cacheSource(this.#bundles, spec.bundle_sha, bundle);
    }
    // Facet id is class-scoped within the host so distinct classes never collide.
    const facetId = `${spec.storage_class || spec.class}/${spec.id}`;
    this.#touchFacet(facetId);
    // Version-driven lazy restart (ADR-081): the facet holds the (version, sha)
    // it was built from, so a deploy that changes either must abort this facet
    // (only this one) and let the next get() construct it from the new bundle.
    // SQLite is preserved (abort, never delete).
    const built = this.#facetVersion.get(facetId);
    if (built !== undefined && built !== buildKey) {
      await this.#switchFacet(facetId);
    }
    // #activeFacets is only the number of in-flight requests; it is not a
    // resident-isolate bound.  Use the loader reference set, which also
    // includes facets whose JS stub was evicted from the CountLRU.
    if (!this.#facets.has(facetId) && !this.#facetLoader.has(facetId) && this.#facetLoader.size >= FACET_CACHE_MAX) {
      await this.#sweepFacets(true);
      if (this.#facetLoader.size >= FACET_CACHE_MAX) throw new Error("do_runtime_capacity");
    }
    await this.#admitFacet(facetId, spec);
    const expectedAdmission = this.#facetAdmission.get(facetId);
    const assertAdmission = () => {
      if (this.#facetAdmission.get(facetId) !== expectedAdmission || this.#facetRetirementNeeded.has(facetId)) throw new Error("do_runtime_capacity");
    };
    const facet = this.ctx.facets.get(facetId, async () => {
      await refreshLogCapture(this.env);
      assertAdmission();
      // CF parity: a Durable Object's env must expose the worker's bindings.
      // Fetch the worker's binding spec once (cold path); the tenant's base class
      // (cellhive-do.js) builds the facades and merges them into this.env, since
      // workerd constructs the facet itself and its class cannot be subclassed.
      let bs = { bindings: {}, vars: {} };
      let policyLoaded = false;
      try {
        const r = await fetch(
          this.env.CELL_URL.replace(/\/$/, "") + "/v1/internal/do/bindings?ns=" +
            encodeURIComponent(spec.namespace) + "&worker=" + encodeURIComponent(spec.worker) +
            (spec.version === undefined || spec.version === null ? "" : "&version=" + encodeURIComponent(spec.version)),
          { headers: await internalHeaders(this.env.CELL_TOKEN) },
        );
        if (r.ok) { bs = await r.json(); policyLoaded = true; }
      } catch (e) {
        /* no bindings: DO runs with the host env only */
      }
      assertAdmission();
      // Legacy Durable Object classes (fetch/alarm/webSocket* but no
      // DurableObject base) are not RPC-capable, and facets must be. Cloudflare
      // accepts them, so generate a facet entry module that wraps every DO class
      // the worker binds in a platform subclass delegating to an inner instance.
      const doClasses = [];
      for (const b of Object.values(bs.bindings || {})) {
        if (b && b.kind === "do") {
          const c = b.class || b.storage_class;
          if (c && !doClasses.includes(c)) doClasses.push(c);
        }
      }
      const facetSrc = renderFacetModule(doClasses);
      const tailOn = policyLoaded && tailEnabled(this.env, spec.namespace, spec.worker);
      const facetMain = facetSrc ? "cellhive-facet.js" : "bindings-wrapper.js";
      const buildPolicy = bs.bundle_sha === spec.bundle_sha ? bs : spec;
      let sandbox;
      const container = bs.containers?.find(c => c.class_name === spec.class);
      if (container && this.env.SANDBOX) {
        const identity = new TextEncoder().encode(JSON.stringify([
          spec.namespace, spec.storage_id || spec.worker, spec.storage_class || spec.class, spec.id,
        ]));
        const scope = Array.from(new Uint8Array(await crypto.subtle.digest("SHA-256", identity)), byte => byte.toString(16).padStart(2, "0")).join("");
        assertAdmission();
        const appBytes = new TextEncoder().encode([
          spec.namespace, spec.worker, spec.storage_id || "", spec.storage_class || spec.class,
        ].join("\0"));
        const appDigest = new Uint8Array(await crypto.subtle.digest("SHA-256", appBytes)).subarray(0, 16);
        const application = Array.from(appDigest, byte => byte.toString(16).padStart(2, "0")).join("");
        assertAdmission();
        const props = {scope, application, namespace: spec.namespace, images: container.images || {}};
        const status = await sandboxCall(this.env, props, "GET", "/status");
        assertAdmission();
        sandbox = {
          transport: this.ctx.exports.SandboxTransport({props}),
          images: props.images,
          id: status.state === "Running" || status.state === "Pending" ? status.id : undefined,
        };
      }
      const workerCode = {
        compatibilityDate: buildPolicy.compat_date || "2026-06-15",
        compatibilityFlags: [...new Set([...(buildPolicy.compat_flags || []).filter(f => f !== "no_nodejs_als"), "nodejs_als"])],
        limits: workerLimits(spec.limits),
        // Keep the lifecycle entrypoint alongside the DO exports so the host
        // can retire the loaded Worker after its last facet is released.
        mainModule: "cellhive-entry.js",
        modules: Object.assign(
          facetSrc ? { "cellhive-facet.js": facetSrc } : {},
          {
            "cellhive-entry.js": `export * from ${JSON.stringify(facetMain)}; export { CellHiveLifecycle } from "__cellhive-lifecycle.js";`,
            "__cellhive-lifecycle.js": LIFECYCLE_SRC,
            // Only binding-name metadata enters the wrapper; platform secrets
            // remain in the host worker (ADR-186).
            "bindings-wrapper.js": platformConsts(bs.bindings) + this.env.BINDINGS_WRAPPER_SRC,
            "__cellhive-bindings.js": platformConsts(bs.bindings) + BINDING_INIT_SOURCE,
            // Apply the alarm base-class import rewrite to each decoded
            // module so the artifact envelope remains intact.
            ...tenantModules(bundle, false, (code, name) => {
              const base = (name ? "../".repeat(name.split("/").length) : "") + "cellhive-do.js";
              return code.replaceAll('"cloudflare:workers"', JSON.stringify(base))
                .replaceAll("'cloudflare:workers'", JSON.stringify(base));
            }),
            "cellhive-do.js": this.env.CELLHIVE_DO_SRC,
            "facades.js": this.env.FACADES_SRC,
            "rpc-codec.js": this.env.RPC_CODEC_SRC,
            "__cellhive-container.js": this.env.CONTAINER_SRC,
            "__cellhive-quota.js": quotaSource(spec.limits?.subrequests, bs.bindings),
          },
        ),
        env: buildFacetEnv(this.ctx, this.env, bs, spec),
        globalOutbound: this.env.OUTBOUND, // tenant DO: public-only (I-09)
        ...(tailOn ? { tails: [this.ctx.exports.TenantTail({
          props: { namespace: spec.namespace, worker: spec.worker, version: spec.version || 0 },
        })] } : {}),
      };
      const fullLoaderId = loaderId + (tailOn ? "~t" : "~n");
      const loaded = checkedWorkerGet(this.env.LOADER, fullLoaderId, workerCode, bs.vars, bs.bindings, "do");
      retainLoadedWorker(fullLoaderId, this.#facetRef(facetId), loaded);
      this.#facetLoader.set(facetId, fullLoaderId);
      const cls = loaded.getDurableObjectClass(spec.class, {
        props: {
          namespace: spec.namespace, worker: spec.worker, class: spec.class, shard: spec.shard,
          cellObjectID: spec.id,
          ...(sandbox ? {sandbox} : {}),
          alarmBridge: this.ctx.exports.AlarmScheduler({ props: {
            namespace: spec.namespace, worker: spec.worker, class: spec.class,
            shard: spec.shard, id: spec.id, storage_class: spec.storage_class, storage_id: spec.storage_id,
          } }),
        },
      });
      return { class: cls, id: facetId };
    });
    // The loader callback runs only on a cold load.  Re-retain here as well so
    // a facet restored from workerd's cache is represented in the global
    // reference set.
    const fullLoaderId = this.#facetLoader.get(facetId);
    if (fullLoaderId) retainLoadedWorker(fullLoaderId, this.#facetRef(facetId), loadedWorkers.get(fullLoaderId)?.loaded);
    this.#facetVersion.set(facetId, buildKey);
    this.#facets.set(facetId, facet);
    this.#touchFacet(facetId);
    return facet;
  }

  // #bind reports this host actor's identity to the supervisor: name is the
  // hostId (contains storage_id) and toString() is the deterministic 64-hex
  // filename prefix that keys <hash>.sqlite / <hash>.<n>.sqlite (ADR-084).
  async #bind() {
    const base = this.env.GATE_URL || "";
    if (!base) return;
    const hash = this.ctx.id.toString();
    if (boundActors.has(hash)) return;
    boundActors.add(hash);
    await reportHostBinding(this.env, { host_id: this.ctx.id.name, host_hash: hash });
  }

  #bundles = sourceCache(BUNDLE_CACHE_MAX);
  // Facet identity must survive cache pressure: workerd's facet build callback
  // runs only on first get(), so dropping the version entry would reuse a
  // resident facet after a version change (ADR-081). Keep the version map
  // complete (string keys are small); bound only the stub map. Evicting a stub
  // never aborts the facet: SQLite and active sockets stay with workerd, and
  // the next access either reuses the resident facet or cold-loads it.
  #facetVersion = new Map();
  #facets = new CountLRU(FACET_CACHE_MAX);
  #facetLoader = new Map();
  #facetAdmission = new Map();
  #facetAdmitting = new Map();
  #facetPreparing = new Map();
  #facetBuilding = new Map();
  #facetSwitching = new Map();
  #facetSocketGeneration = new Map();
  #facetRetiring = new Map();
  #facetRetirementNeeded = new Set();
  #facetLastUsed = new Map();
  #facetActive = new Map();
  #facetSockets = new Map();
  #activeFacets = 0;
  #lastSweep = 0;
  #sweepTimer = null;
}

async function fetchBundle(env, sha) {
  const q = "?sha=" + encodeURIComponent(sha);
  const headers = await internalHeaders(env.CELL_TOKEN);
  const signed = await fetch(env.CELL_URL + "/v1/internal/bundle-url" + q, { headers });
  if (signed.ok) {
    const { url } = await signed.json();
    if (url && !url.startsWith("file:")) {
      const direct = await fetch(url);
      if (!direct.ok) throw new Error("GET bundle " + sha + " -> " + direct.status);
      return await direct.text();
    }
  } else if (signed.status !== 404 && signed.status !== 501) {
    throw new Error("GET bundle URL " + sha + " -> " + signed.status);
  }
  const r = await fetch(env.CELL_URL + "/v1/internal/bundle" + q, { headers });
  if (!r.ok) throw new Error("GET bundle " + sha + " -> " + r.status);
  return await r.text();
}

async function post(env, path, body, signal) {
  return fetch(env.CELL_URL + path, {
    signal,
    method: "POST",
    headers: { ...await internalHeaders(env.CELL_TOKEN), "content-type": "application/json" },
    body: JSON.stringify(body),
  });
}

function fnv1a(s) {
  let h = 0x811c9dc5;
  for (let i = 0; i < s.length; i++) {
    h ^= s.charCodeAt(i);
    h = Math.imul(h, 0x01000193) >>> 0;
  }
  return h >>> 0;
}

// reportRouterBinding tells the supervisor which storage_id/class a hostId maps
// to (the router knows the spec; the host actor knows the hash). Best-effort.
async function reportRouterBinding(env, hostIdName, body) {
  if (!env.GATE_URL) return;
  if (boundRouters.has(hostIdName)) return;
  boundRouters.add(hostIdName);
  await reportHostBinding(env, body);
}

async function reportHostBinding(env, body) {
  const base = env.GATE_URL || "";
  if (!base) return;
  try {
    await fetch(base.replace(/\/$/, "") + "/internal/do/bind", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify(body),
    });
  } catch (e) {
    /* best-effort; capture falls back to relpath scopes */
  }
}

// gateSync asks the do-supervisor to capture+prove this host's SQLite files.
// Returns a Response to fail with, or null when the gate is disabled/ok.
async function gateSync(env, parentSpan, hostId, hostHash, spec) {
  const base = env.GATE_URL || "";
  if (!base) return null;
  const span = startSpan("do.gate", { kind: "internal" }, parentSpan);
  const gateHeaders = {};
  const tp = traceparentForSpan(span);
  if (tp) gateHeaders["traceparent"] = tp;
  gateHeaders["content-type"] = "application/json";
  try {
    const r = await fetch(base.replace(/\/$/, "") + "/sync-all", {
      method: "POST", headers: gateHeaders,
      body: JSON.stringify({ host_id: hostId, host_hash: hostHash,
        storage_id: spec.storage_id || "", class: spec.storage_class || spec.class,
        owner_scope: `${spec.namespace}/__do__/${spec.worker}~${spec.storage_class || spec.class}~shard${spec.shard}`,
        owner_node: spec.owner_node || "", owner_epoch: spec.owner_epoch || 0 }),
    });
    if (!r.ok) {
      doStats.gateTimeouts++;
      endSpan(span, { code: 2, message: "gate_" + r.status });
      return json({ error: "result_unknown", reason: "gate_" + r.status }, 409);
    }
    endSpan(span, { code: 1 });
    return null;
  } catch (e) {
    doStats.gateTimeouts++;
    endSpan(span, { code: 2, message: "gate_transport" });
    return json({ error: "result_unknown", reason: "gate_transport" }, 409);
  }
}

// reportAlarm tells cell-agent this object's current alarm due time (0 = clear).
async function reportAlarm(env, spec, dueMs, alarmId) {
  const response = await fetch(env.CELL_URL + "/v1/internal/do/alarm/upsert", {
    method: "POST",
    headers: { ...await internalHeaders(env.CELL_TOKEN), "content-type": "application/json" },
    body: JSON.stringify({
      namespace: spec.namespace, worker: spec.worker, class: spec.class, shard: spec.shard,
      id: spec.id, bundle_sha: spec.bundle_sha, storage_class: spec.storage_class || spec.class,
      storage_id: spec.storage_id || "", due_ms: typeof dueMs === "number" ? dueMs : 0,
      alarm_id: alarmId || "",
    }),
  });
  if (!response.ok) throw new Error("alarm handoff failed: " + response.status);
}

// authorize accepts the internal token (full access) or a signed owner ticket
// (invoke-only). It returns { ok, ticket } with the ticket claims, or null.
async function authorize(req, env) {
  if (await authorized(req, env.CELL_TOKEN)) return { ok: true, ticket: null };
  const t = await verifyTicket(env, bearer(req), Date.now());
  if (t) return { ok: true, ticket: t };
  return { ok: false, ticket: null };
}

// verifyTicket checks the HMAC and expiry of a DO owner ticket (ADR-105).
async function verifyTicket(env, token, nowMs) {
  const c = await verifyJWT(env.DO_TICKET_SECRET, token, "token/do-ticket", "internal", Math.floor(nowMs / 1000));
  if (!c || typeof c.ns !== "string" || !c.ns || typeof c.worker !== "string" || !c.worker ||
      typeof c.storage_class !== "string" || !c.storage_class || !Number.isInteger(c.shard) || c.shard < 0 || c.shard >= SHARD_COUNT) return null;
  if (typeof c.execution !== "string" || c.exp - c.iat > 30 || Object.keys(c).some(k => !["ver", "type", "sub", "aud", "iat", "exp", "ns", "worker", "storage_class", "shard", "execution"].includes(k))) return null;
  return c;
}

function json(o, status) {
  return new Response(JSON.stringify(o), {
    status: status || 200,
    headers: { "content-type": "application/json" },
  });
}

async function sandboxCall(env, props, method, path, {id, options, input, body, signal} = {}) {
  const headers = {
    authorization: "Bearer " + env.CELL_TOKEN,
    "x-cellhive-attachment": props.scope,
    "x-cellhive-images": JSON.stringify(Object.values(props.images)),
  };
  if (path === "/start" && props.application) {
    headers["x-cellhive-application"] = props.application;
    headers["x-cellhive-sandbox-namespace"] = props.namespace;
  }
  if (id !== undefined) headers["x-cellhive-instance"] = id;
  if (options !== undefined) headers["x-cellhive-exec"] = options;
  const response = await env.SANDBOX.fetch("http://sandbox" + path, {
    method, headers, body: body === undefined ? input : JSON.stringify(body), signal,
  });
  if (!response.ok) {
    const error = new Error("Sandbox " + path + " failed (HTTP " + response.status + ")");
    if (response.status === 404) error.name = "ContainerStopped";
    throw error;
  }
  if (path === "/exec") return response;
  if (response.status === 204) return undefined;
  return response.json();
}

export class SandboxTransport extends WorkerEntrypoint {
  call(path, body, id) {
    const props = this.ctx.props;
    if (path !== "/start" && path !== "/timeout" && path !== "/destroy") throw new Error("Unsupported sandbox operation");
    if (path === "/start" && (!body || !Object.values(props.images).includes(body.image))) {
      throw new TypeError("Expected a configured container image");
    }
    return sandboxCall(this.env, props, "POST", path, {body, id});
  }

  async exec(id, options, input, cancellation) {
    // A stream can cross the workerd RPC boundary. The caller closes it
    // when aborting while the sandbox request is waiting for response headers.
    const reader = cancellation?.getReader();
    const abort = new AbortController();
    let watching = true;
    const stop = () => { if (watching) abort.abort(); };
    if (reader) void reader.read().then(stop, stop);
    try {
      return await sandboxCall(this.env, this.ctx.props, "POST", "/exec", {id, options, input, signal: abort.signal});
    } finally {
      // Once headers arrive, cancellation travels over the exec response body.
      // Canceling the watch also resolves read(), so disarm it first.
      watching = false;
      if (reader) void reader.cancel().catch(() => {});
    }
  }
}
