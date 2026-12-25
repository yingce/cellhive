// CellHive user-runtime — internal privileged dispatch service (:8088).
import { bindingStub, WorkflowBridgeTarget } from "bindings.js";
import { authorized as verifyInternal, internalHeaders } from "jwt.js";
import { budgetErrorBody, checkedWorkerGet, workerLimits } from "budget.js";
import { BINDING_INIT_SOURCE, LOOPBACK_ENTRYPOINT_SOURCE, ByteLRU, cacheSource, sourceCache, textWeight, jsonWeight, quotaSource, invocationSource, tenantModules } from "lifecycle.js";
import { exportLogRecords, exportSpans, traceIds } from "telemetry.js";
import { decode, encode } from "rpc-codec.js";
export { KV, D1Database, R2Bucket, QueueProducer, ServiceBinding, AI, Images, Hyperdrive , DurableObjectNamespace, WorkflowBinding, Vectorize, Assets } from "bindings.js";
export { TenantTail } from "log-tail.js";
import { tailQuery, readLogCapture } from "log-tail.js";
//
// Runs tenant handlers that are not fetch: queue() and scheduled(). It loads the
// tenant's immutable bundle through workerLoader, wrapped by a platform module
// exposing WorkerEntrypoint RPC methods (workerLoader only exposes fetch).
//
//   POST /v1/queues/dispatch
//     { namespace, worker, bundle_sha, version, queue, messages:[{id, body(b64), content_type, attempts}], bindings?, vars? }
//   POST /v1/timers/dispatch
//     { namespace, worker, bundle_sha, version, kind, scheduled_time_ms, cron?, bindings?, vars? }
//
// When a dispatch body omits `bindings`, the worker's binding spec is fetched
// from cell-agent and injected into env, so queue()/
// scheduled()/workflow handlers see the same env as fetch() (ADR-128).

export default {
  async fetch(req, env, ctx) {
    const url = new URL(req.url);
    if (url.pathname === "/_cellhive/internal/images/info" || url.pathname === "/_cellhive/internal/images/output") {
      if (req.method !== "POST") return new Response(null, { status: 405 });
      if (!await verifyInternal(req, env.CELL_TOKEN)) return json({ error: "unauthorized" }, 401);
      const headers = new Headers({ authorization: "Bearer " + env.IMAGES_TOKEN });
      const contentType = req.headers.get("content-type");
      if (contentType !== null) headers.set("content-type", contentType);
      return env.IMAGES_SERVICE.fetch("http://images" + url.pathname.slice("/_cellhive/internal/images".length), {
        method: "POST", headers, body: req.body,
      });
    }
    if (req.method === "GET" && url.pathname === "/v1/internal/logs/events") return tailQuery(req, env);
    if (url.pathname === "/healthz") { scheduleDispatchSweep(env, ctx); return new Response("ok"); }
    if(env.CH_POOL_TARGET&&env.CH_POOL_TARGET!=="null"){
      if(!await authorized(req,env))return json({error:"unauthorized"},401);
      let identity;try{identity=await req.clone().json();}catch(e){return json({error:"bad_json"},400);}
      const target=JSON.parse(env.CH_POOL_TARGET);
      if(identity.namespace!==target.namespace||identity.worker!==target.worker||identity.version!==target.version||identity.bundle_sha!==target.bundle_sha||(identity.storage_id||"")!==(target.storage_id||""))return json({error:"dedicated_target_mismatch"},403);
    }
    if (req.method === "POST" && url.pathname === "/v1/queues/dispatch") {
      if (!await authorized(req, env)) return json({ error: "unauthorized" }, 401);
      return dispatchQueues(req, env, ctx);
    }
    if (req.method === "POST" && url.pathname === "/v1/timers/dispatch") {
      if (!await authorized(req, env)) return json({ error: "unauthorized" }, 401);
      return dispatchTimers(req, env, ctx);
    }
    if (req.method === "POST" && url.pathname === "/v1/workflows/run") {
      if (!await authorized(req, env)) return json({ error: "unauthorized" }, 401);
      return dispatchWorkflows(req, env, ctx);
    }
    if (req.method === "POST" && url.pathname === "/v1/services/fetch") {
      if (!await authorized(req, env)) return json({ error: "unauthorized" }, 401);
      return dispatchServiceFetch(req, env, ctx);
    }
    if (req.method === "POST" && url.pathname === "/v1/services/run") {
      if (!await authorized(req, env)) return json({ error: "unauthorized" }, 401);
      return dispatchServiceRun(req, env, ctx);
    }
    return new Response("not found", { status: 404 });
  },
};

// Dispatch endpoints are privileged: only the cell-agent may call them with the
// dispatch-role token (Tier-1, ADR-075). Constant-time compare.
function authorized(req, env) {
  return verifyInternal(req, env.DISPATCH_TOKEN, "dispatch");
}

async function dispatchQueues(req, env, ctx) {
  const body = await readJSON(req);
  if (body.error) return json({ error: "bad_json", message: body.error }, 400);
  const { namespace, worker, bundle_sha, queue, messages } = body;
  if (!namespace || !worker || !bundle_sha || !queue || !Array.isArray(messages)) {
    return json({ error: "bad_request", message: "namespace, worker, bundle_sha, queue, messages are required" }, 400);
  }
  const invocation = await startInvocation(env, body, "queue");
  let stub;
  try {
    stub = await loadWorker(env, ctx, body);
  } catch (e) {
    await finishInvocationBestEffort(env, invocation, {error:String(e), error_stack:typeof e?.stack === "string"?e.stack:"", failure_stage:"worker_load"});
    return workerLoadFailure(e);
  }
  const batch = messages.map((m) => ({
    id: m.id,
    // CF types message.body by content type (ADR-155): JSON is parsed, text is a
    // string, anything else is a byte array.
    body: decodeBody(m.body, m.content_type),
    contentType: m.content_type,
    attempts: m.attempts,
    timestamp: new Date(m.timestamp || Date.now()),
    metadata: m.metadata || undefined,
  }));
  // The batch crosses an isolate boundary over RPC, and structured clone drops
  // non-index array properties and functions — so send a plain payload and let
  // the tenant-side wrapper build the CF MessageBatch (ADR-154).
  const payload = { messages: batch, queue, traceparent: body.traceparent, request_id: body.request_id };
  try {
    const execution = await stub.getEntrypoint("CellHiveHost").handleQueue(payload);
    await finishInvocationBestEffort(env, invocation, execution);
    if (execution.error) return json({ error:"handler_failed", message:execution.error, invocation_id:invocation.invocation_id },500);
    const out = execution.value;
    // The wrapper returns {result, ack, retry}; older returns are the raw value.
    const result = publicInvocationResult(out && typeof out === "object" && "result" in out ? out.result : out);
    return json({
      ok: true, queue, worker, handled: batch.length,
      result: result === undefined ? null : result,
      ack: (out && out.ack) || [],
      retry: (out && out.retry) || [],
      invocation_id: invocation.invocation_id,
    });
  } catch (e) {
    await finishInvocationBestEffort(env, invocation, {error:String(e), error_stack:typeof e?.stack === "string"?e.stack:"", failure_stage:"dispatch"});
    return json({ error: "handler_failed", message: String(e) }, 500);
  }
}

async function dispatchTimers(req, env, ctx) {
  const body = await readJSON(req);
  if (body.error) return json({ error: "bad_json", message: body.error }, 400);
  const { namespace, worker, bundle_sha, kind, scheduled_time_ms, cron } = body;
  if (!namespace || !worker || !bundle_sha) {
    return json({ error: "bad_request", message: "namespace, worker, bundle_sha are required" }, 400);
  }
  const invocation = await startInvocation(env, body, "cron");
  let stub;
  try {
    stub = await loadWorker(env, ctx, body, true);
  } catch (e) {
    await finishInvocationBestEffort(env, invocation, {error:String(e), error_stack:typeof e?.stack === "string"?e.stack:"", failure_stage:"worker_load"});
    return workerLoadFailure(e);
  }
  const event = { scheduledTime: scheduled_time_ms || Date.now(), cron: cron || undefined, traceparent: body.traceparent, request_id: body.request_id };
  try {
    const execution = await stub.getEntrypoint("CellHiveHost").handleScheduled(event);
    await finishInvocationBestEffort(env, invocation, execution);
    if (execution.error) return json({error:"handler_failed",message:execution.error,invocation_id:invocation.invocation_id,...errorDiagnostics(stackErrorName(execution.error_stack),execution.error_stack)},500);
    return json({ ...execution.value,result:publicInvocationResult(execution.value?.result), kind: kind || "cron", worker, scheduled_time_ms: event.scheduledTime,invocation_id:invocation.invocation_id });
  } catch (e) {
    await finishInvocationBestEffort(env, invocation, {error:String(e), error_stack:typeof e?.stack === "string"?e.stack:"", failure_stage:"dispatch"});
    let name="",stack="";try{name=e&&e.name;stack=e&&e.stack;}catch{}
    return json({ error: "handler_failed", message: String(e), ...errorDiagnostics(name,stack) }, 500);
  }
}

// Invocation records are observability, not part of the handler's result. They
// leave the runtime as OTLP log records (or the trusted local log pipe); a
// failure must not turn a successful handler into a retryable 500: timers would
// re-run side effects forever and queue/workflow dispatches would repeat
// already-committed work.
async function finishInvocationBestEffort(env, invocation, execution) {
  try {
    await finishInvocation(env, invocation, execution);
  } catch (e) {
    console.error("cellhive: invocation log export failed", String(e));
  }
}

async function startInvocation(env,body,kind) {
  // The versioned policy is authoritative. If its lookup fails, keep running
  // the handler but do not persist a possibly opted-out Worker's invocation.
  const source = kind === "queue" ? [body.namespace,body.worker,body.queue,(body.messages||[]).map(m=>m.id).sort()]
    : kind === "workflow" ? [body.namespace,body.worker,body.workflow,body.id]
    : kind === "fetch" ? [body.namespace,body.worker,body.request_id || crypto.randomUUID()]
    : body.token ? [body.namespace,body.worker,body.token] : [body.namespace,body.worker,body.scheduled_time_ms,body.cron];
  const digest = new Uint8Array(await crypto.subtle.digest("SHA-256",new TextEncoder().encode(JSON.stringify(source))));
  const logical = [...digest].map(b=>b.toString(16).padStart(2,"0")).join("");
  const messages=[];
  if(kind==="queue")for(const message of body.messages||[]){
    const identity=[body.namespace,message.source_queue||body.queue,message.source_generation||"",message.source_id||message.id];
    const digest=new Uint8Array(await crypto.subtle.digest("SHA-256",new TextEncoder().encode(JSON.stringify(identity))));
    messages.push({id:message.id,logical_id:"message:"+[...digest].map(b=>b.toString(16).padStart(2,"0")).join(""),attempt:Math.max(1,message.attempts||1)});
  }
  const producerLinks = kind === "queue" ? (body.messages||[]).map(m => ({
    message_id: m.id, request_id: m.producer_request_id || "", traceparent: m.producer_traceparent || "",
  })).filter(link => link.request_id || link.traceparent) : [];
  const invocationId = crypto.randomUUID();
  const requestId = body.request_id || invocationId;
  const traceparent = body.traceparent || freshTraceparent();
  body.request_id = requestId;
  body.traceparent = traceparent;
  return {
    invocation_id:invocationId,request_id:requestId,traceparent,logical_id:kind+":"+logical,namespace:body.namespace,worker:body.worker,kind,resource:body.queue||body.cron||body.workflow||"",
    attempt:kind==="queue"?Math.max(1,...(body.messages||[]).map(m=>m.attempts||1)):(Number.isSafeInteger(body.attempt)&&body.attempt>0?body.attempt:null),
    scheduled_time_ms:kind==="cron"&&Number.isSafeInteger(body.scheduled_time_ms)?body.scheduled_time_ms:null,
    started_ms:Date.now(),status:"running",messages,producer_links:producerLinks,
    _logging_enabled: env.CH_INVOCATION_LOGS === "1",
  };
}

function freshTraceparent() {
  const hex = (bytes) => [...crypto.getRandomValues(new Uint8Array(bytes))].map((b) => b.toString(16).padStart(2, "0")).join("");
  return `00-${hex(16)}-${hex(8)}-01`;
}

// The batch has its own root identity. Distinct messages may originate from
// different requests, including several messages from the same request.
function queueConsumerSpan(record, traceId, spanId, status, finishedMs) {
  const links = [];
  for (const producer of record.producer_links || []) {
    const match = /^00-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})$/.exec(producer.traceparent);
    if (!match || /^0+$/.test(match[1]) || /^0+$/.test(match[2])) continue;
    links.push({
      trace_id: match[1], span_id: match[2], flags: parseInt(match[3], 16),
      attributes: {"messaging.message.id": producer.message_id, "cellhive.producer_request_id": producer.request_id},
    });
  }
  return {
    name: "queue.consume", kind: "consumer", trace_id: traceId, span_id: spanId,
    start_unix_nano: record.started_ms * 1e6, end_unix_nano: finishedMs * 1e6,
    attributes: {
      "cellhive.namespace": record.namespace, "cellhive.worker": record.worker,
      "messaging.destination.name": record.resource, "cellhive.outcome": status,
    },
    status_code: status === "failed" ? 2 : 0,
    links,
  };
}

async function finishInvocation(env, record, execution) {
  if (!record._logging_enabled && record.kind !== "queue") return;
  const value=execution.value||{};
  const error=execution.error || (value.ok===false?value.error:"") || "";
  const retry=(value.retry||[]).length>0;
  const retries=execution.error?[]:(value.retry||[]);
  const retryIDs=new Set(retries.map(r=>r.id));
  const ack=execution.error?[]:(record.messages||[]).filter(m=>!retryIDs.has(m.id)).map(m=>m.id);
  const finishedMs=Date.now();
  const status=error?"failed":retry?"retry":"success";
  const [traceId,spanId]=traceIds(record.traceparent);
  if (record.kind === "queue" && traceId && spanId) {
    await exportSpans(env, [queueConsumerSpan(record, traceId, spanId, status, finishedMs)]);
  }
  if (!record._logging_enabled) return;
  const diagnostics=errorDiagnostics(stackErrorName(execution.error_stack || value.error_stack),execution.error_stack || value.error_stack);
  const stage=execution.failure_stage || "handler";
  const result=stage==="worker_load"?"not_started":stage==="dispatch"?"unknown":stage==="handler_response"?"returned":error?"threw":"returned";
  const attributes={
    "cellhive.invocation":true,
    "cellhive.invocation_id":record.invocation_id,
    "cellhive.namespace":record.namespace,
    "cellhive.worker":record.worker,
    "cellhive.event_type":record.kind,
    "cellhive.request_id":record.request_id,
    "cellhive.logical_id":record.logical_id,
    "cellhive.resource":record.resource,
    "cellhive.attempt":record.attempt,
    "cellhive.scheduled_time_ms":record.scheduled_time_ms,
    "cellhive.outcome_scope":"handler",
    "cellhive.outcome":status,
    "cellhive.started_ms":record.started_ms,
    "cellhive.finished_ms":finishedMs,
    "cellhive.duration_ms":finishedMs-(record.started_ms||finishedMs),
    "cellhive.retry_requested":status==="retry",
    "cellhive.status":Number.isInteger(execution.status)?execution.status:error?500:null,
    "cellhive.status_kind":record.kind==="fetch"?"http":"invocation",
    "cellhive.function_result":result,
    "cellhive.error":String(error).slice(0,2048),
    "cellhive.error_name":error?diagnostics.error_name:null,
    "cellhive.error_frame":error?(diagnostics.error_frame||null):null,
    "cellhive.failure_stage":error?(execution.failure_stage||"handler"):null,
    // The failure boundary does not establish who caused the failure.
    "cellhive.error_origin":error?(result==="threw"||result==="returned"?"user_function":"unknown"):null,
    "cellhive.ack_count":ack.length,
    "cellhive.retry_count":retryIDs.size,
  };
  if (record.producer_links?.length) attributes["cellhive.producer_links"]=JSON.stringify(record.producer_links);
  // Console stays with Tail (memory ring / optional OTLP via Tail). Only the
  // attempt metadata leaves through this path.
  await exportLogRecords(env,[{
    message:"invocation", atMs:finishedMs, severityText:status==="failed"?"error":"info",
    severityNumber:status==="failed"?17:9, traceparent:record.traceparent, traceId, spanId, attributes,
  }]);
}

function publicInvocationResult(value){
  if(value===undefined)return null;
  try{JSON.stringify(value);return value;}catch{return encode(value);}
}

async function dispatchServiceFetch(req, env, ctx) {
  const body = await readJSON(req);
  if (body.error) return json({ error: "bad_json", message: body.error }, 400);
  const { namespace, worker, bundle_sha, version, bindings, vars, method, url: targetURL, content_type, entrypoint, headers } = body;
  if (!namespace || !worker || !bundle_sha) {
    return json({ error: "bad_request", message: "namespace, worker, bundle_sha are required" }, 400);
  }
  const invocation = await startInvocation(env, body, "fetch");
  let stub;
  try {
    stub = await loadWorker(env, ctx, { namespace, worker, bundle_sha, version, storage_id: body.storage_id, bindings: bindings || {}, vars: vars || {} });
  } catch (e) {
    await finishInvocationBestEffort(env,invocation,{error:String(e),error_stack:typeof e?.stack === "string"?e.stack:"",failure_stage:"worker_load",status:502});
    return workerLoadFailure(e);
  }
  const m = method || "GET";
  const init = { method: m };
  const initHeaders = Object.assign({}, headers || {});
  if (m !== "GET" && m !== "HEAD") {
    const raw = body.body ? atob(body.body) : "";
    const bytes = new Uint8Array(raw.length);
    for (let i = 0; i < raw.length; i++) bytes[i] = raw.charCodeAt(i);
    init.body = bytes;
    if (!initHeaders["content-type"] && !initHeaders["Content-Type"]) {
      initHeaders["content-type"] = content_type || "text/plain";
    }
  }
  if (body.traceparent && !initHeaders.traceparent) initHeaders.traceparent = body.traceparent;
  init.headers = initHeaders;
  try {
    const host = stub.getEntrypoint("CellHiveHost");
    const req = new Request(targetURL || "http://service/", init);
    const r = entrypoint ? await host.callMethod(entrypoint, "fetch", [req]) : await host.handleFetch(req);
    const respHeaders = {};
    r.headers.forEach((v, k) => {
      if (k.toLowerCase() === "content-type") return;
      respHeaders[k] = v;
    });
    const outHeaders = { "content-type": r.headers.get("content-type") || "text/plain" };
    try { outHeaders["x-cellhive-resp-headers"] = btoa(JSON.stringify(respHeaders)); } catch (e) { /* non-Latin header */ }
    const bytes = await r.arrayBuffer();
    await finishInvocationBestEffort(env,invocation,{status:r.status,error:r.status>=500?"Handler returned HTTP "+r.status:"",failure_stage:"handler_response"});
    return new Response(bytes, { status: r.status, headers: outHeaders });
  } catch (e) {
    await finishInvocationBestEffort(env,invocation,{error:String(e),error_stack:typeof e?.stack === "string"?e.stack:"",failure_stage:"dispatch",status:500});
    return json({ error: "service_failed", message: String(e) }, 500);
  }
}

async function dispatchServiceRun(req, env, ctx) {
  const body = await readJSON(req);
  if (body.error) return json({ error: "bad_json", message: body.error }, 400);
  const { namespace, worker, bundle_sha, version, entrypoint, method, args, bindings, vars } = body;
  if (!namespace || !worker || !bundle_sha || !method) {
    return json({ error: "bad_request", message: "namespace, worker, bundle_sha, method are required" }, 400);
  }
  let stub;
  try {
    stub = await loadWorker(env, ctx, { namespace, worker, bundle_sha, version, storage_id: body.storage_id, bindings: bindings || {}, vars: vars || {} });
  } catch (e) {
    return workerLoadFailure(e);
  }
  try {
    const host = stub.getEntrypoint("CellHiveHost");
    const result = await host.callMethod(entrypoint || "", method, args || [], body.traceparent);
    return json({ result: result === undefined ? null : result });
  } catch (e) {
    return json({ error: "service_failed", message: String(e) }, 500);
  }
}

async function dispatchWorkflows(req, env, ctx) {
  const body = await readJSON(req);
  if (body.error) return json({ error: "bad_json", message: body.error }, 400);
  const { namespace, worker, bundle_sha, workflow, class_name, id } = body;
  if (!namespace || !worker || !bundle_sha || !workflow || !class_name || !id) {
    return json({ error: "bad_request", message: "namespace, worker, bundle_sha, workflow, class_name, id are required" }, 400);
  }
  const invocation = await startInvocation(env, body, "workflow");
  let stub;
  try {
    stub = await loadWorkflowWorker(env, ctx, body);
  } catch (e) {
    await finishInvocationBestEffort(env, invocation, { error: String(e) });
    return workerLoadFailure(e);
  }
  try {
    const bridge = new WorkflowBridgeTarget(env, {
      ns: body.namespace,
      worker: body.worker,
      workflow: body.workflow,
      id: body.id,
      run: body.run_token || "",
      traceparent: body.traceparent,
    });
    const out = await stub.getEntrypoint("CellHiveWorkflow").handleRun(class_name, {
      instanceId: id,
      event: { payload: decodeBody(body.params, "application/json"), instanceId: id, timestamp: new Date() },
      traceparent: body.traceparent,
      request_id: body.request_id,
    }, bridge);
    await finishInvocationBestEffort(env, invocation, { value: { result: out }, error: out?.status === "errored" ? out.error || "workflow errored" : "" });
    return json({ ok: true, workflow, id, ...(out || {}) });
  } catch (e) {
    await finishInvocationBestEffort(env, invocation, { error: String(e) });
    return json({ error: "workflow_failed", message: String(e) }, 500);
  }
}

// Live log-capture demand (ADR-238): queue/scheduled/workflow dispatch loads
// the tenant worker with native Tail only while a subscription exists. The
// answer is refreshed (at most once per second) before each load because
// dispatch is low-frequency and a stale answer could miss the first event.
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
  if (captureMode === "all") return true;
  if (!captureOK) return true; // endpoint unavailable: preserve legacy behavior
  return captureWorkers.has(ns + "/" + worker);
}

function variantSuffix(tailOn) {
  return tailOn ? "~t" : "~n";
}

// loadWorkflowWorker rewrites the tenant's `cloudflare:workers` import to the
// platform WorkflowEntrypoint base and loads the workflow wrapper (P2 workflows).
async function loadWorkflowWorker(env, ctx, body) {
  await refreshLogCapture(env);
  // Include the version when given: a binding/vars-only redeploy keeps the sha
  // but must not reuse the old isolate/env (see loader.js workerStub).
  const spec = await specFor(env, body);
  const resolvedVersion = body.version > 0 ? body.version : spec.version;
  const wfVer = resolvedVersion != null ? `${resolvedVersion}-` : "";
  const tailOn = spec.ok !== false && tailEnabled(env, body.namespace, body.worker);
  const loaderId = `${body.namespace}/${body.worker}@${wfVer}${body.bundle_sha}${spec.storage_id ? "~s" + encodeURIComponent(spec.storage_id) : ""}~wf${variantSuffix(tailOn)}`;
  const cached = dispatchWorkers.get(loaderId);
  if (cached) {
    cached.lastUsed = Date.now();
    return getDispatchWorker(env, ctx, loaderId, cached);
  }
  const workerCode = {
    compatibilityDate: body.compat_date || spec.compat_date || "2026-06-15",
    compatibilityFlags: [...new Set([...(body.compat_flags || spec.compat_flags || []).filter(f => f !== "no_nodejs_als"), "nodejs_als"])],
    limits: workerLimits(body.limits || spec.limits, env.CH_POOL_MODE === "1"),
    mainModule: "entry.js",
    modules: {
      "entry.js": `export * from "workflow-wrapper.js"; export { CellHiveLifecycle } from "__cellhive-lifecycle.js";`,
      "__cellhive-lifecycle.js": `import { WorkerEntrypoint, abortIsolate } from "cloudflare:workers"; export class CellHiveLifecycle extends WorkerEntrypoint { retire() { abortIsolate("cellhive: retired"); } }`,
      "workflow-wrapper.js": platformConsts(spec && spec.bindings) + env.WF_WRAPPER_SRC,
      "__cellhive-bindings.js": platformConsts(spec && spec.bindings) + BINDING_INIT_SOURCE,
      "cellhive-workflow.js": env.WF_BASE_SRC,
      ...await dispatchModules(env, body.bundle_sha, "workflow"),
      "facades.js": env.FACADES_SRC,
      "rpc-codec.js": env.RPC_CODEC_SRC,
      "__cellhive-quota.js": quotaSource((body.limits || spec.limits)?.subrequests, spec.bindings),
    },
  };
  const entry = {
    template: workerCode, vars: spec.vars, bindings: spec.bindings,
    tailProps: tailOn ? { namespace: body.namespace, worker: body.worker, version: body.version || 0 } : null,
    lastUsed: Date.now(), idleMs: DISPATCH_WORKFLOW_IDLE_MS,
  };
  const loaded = getDispatchWorker(env, ctx, loaderId, entry);
  dispatchWorkers.set(loaderId, entry);
  scheduleDispatchSweep(env, ctx);
  return loaded;
}

// platformConsts renders binding names and a Tail-only correlation key into
// the trusted wrapper. The key authorizes no platform API; platform role
// credentials and URLs remain in the host (ADR-186/230).
function platformConsts(spec, tailKey = "") {
  const names = (kind) => Object.entries(spec || {}).filter(([, b]) => b && b.kind === kind).map(([n]) => n);
  const imagesNames = names("images");
  const images = imagesNames.length ? `, imagesBindings: ${JSON.stringify(imagesNames)}` : "";
  return `;const __cellhivePlatform = Object.freeze({ tracedBindings: ${JSON.stringify(Object.entries(spec || {}).filter(([, s]) => s.kind !== "hyperdrive").map(([name]) => name))}, kvBindings: ${JSON.stringify(names("kv"))}, d1Bindings: ${JSON.stringify(names("d1"))}, r2Bindings: ${JSON.stringify(names("r2"))}${images}, queueBindings: ${JSON.stringify(names("queue"))}, doBindings: ${JSON.stringify(names("do"))} }); const __cellhiveTailKey = ${JSON.stringify(tailKey)};\n`;
}

// tenantEnv builds the loaded env: vars + migrated entrypoint stubs. The
// Platform credentials remain in the trusted host and are neither placed here
// nor rendered into the module-scope __cellhivePlatform metadata (ADR-186).
function tenantEnv(env, ctx, spec, vars) {
  const out = Object.assign({}, vars || {});
  const unmigrated = {};
  for (const [name, b] of Object.entries(spec || {})) {
    const stub = bindingStub(ctx, b);
    if (stub !== undefined) out[name] = stub;
    else unmigrated[name] = b;
  }
  // All binding kinds are platform-side stubs now; a leftover entry means a
  // new kind was added without a stub, and the old facade fallback has no
  // transport any more — fail loudly instead of dropping the binding.
  if (Object.keys(unmigrated).length > 0) {
    console.error("cellhive: binding kinds without a platform stub:", Object.keys(unmigrated).join(","));
  }
  return out;
}

async function loadWorker(env, ctx, body, cron = false) {
  await refreshLogCapture(env);
  const spec = await specFor(env, body);
  const tailOn = spec.ok !== false && tailEnabled(env, body.namespace, body.worker);
  // Separate delete/recreate incarnations even when version and SHA are reused.
  // Use resolved metadata so legacy producers need not supply storage_id.
  const resolvedVersion = body.version > 0 ? body.version : spec.version;
  const ver = resolvedVersion != null ? `${resolvedVersion}-` : "";
  const loaderId = `${body.namespace}/${body.worker}@${ver}${body.bundle_sha}${spec.storage_id ? "~s" + encodeURIComponent(spec.storage_id) : ""}${variantSuffix(tailOn)}${cron ? "~cron" : ""}`;
  const cached = dispatchWorkers.get(loaderId);
  if (cached) {
    cached.lastUsed = Date.now();
    return getDispatchWorker(env, ctx, loaderId, cached);
  }
  const tailKey = tailOn ? crypto.randomUUID() : "";
  const workerCode = {
    compatibilityDate: body.compat_date || spec.compat_date || "2026-06-15",
    compatibilityFlags: [...new Set([...(body.compat_flags || spec.compat_flags || []).filter(f=>f!=="no_nodejs_als"), "nodejs_als"])],
    limits: workerLimits(body.limits || spec.limits, env.CH_POOL_MODE === "1"),
    mainModule: "entry.js",
    modules: {
      "entry.js": cron ? `
        import tenant from "wrapper.js";
        import {withLoopbackContext} from "__cellhive-loopback.js";
        import {prepareLoopbackContext, drainLoopbackMethod} from "__cellhive-invocation.js";
        export default withLoopbackContext(tenant, prepareLoopbackContext, drainLoopbackMethod);
        export * from "wrapper.js";
        export { CellHiveLifecycle } from "__cellhive-lifecycle.js";
      ` : `export * from "wrapper.js"; export { default } from "wrapper.js"; export { CellHiveLifecycle } from "__cellhive-lifecycle.js";`,
      ...(cron ? {"__cellhive-loopback.js": LOOPBACK_ENTRYPOINT_SOURCE} : {}),
      "__cellhive-lifecycle.js": `import { WorkerEntrypoint, abortIsolate } from "cloudflare:workers"; export class CellHiveLifecycle extends WorkerEntrypoint { retire() { abortIsolate("cellhive: retired"); } }`,
      "wrapper.js": platformConsts(spec && spec.bindings, tailKey) + env.WRAPPER_SRC,
      "__cellhive-bindings.js": platformConsts(spec && spec.bindings) + BINDING_INIT_SOURCE,
      ...await dispatchModules(env, body.bundle_sha, "worker"),
      "facades.js": env.FACADES_SRC,
      "rpc-codec.js": env.RPC_CODEC_SRC,
      "__cellhive-quota.js": quotaSource((body.limits || spec.limits)?.subrequests, spec.bindings),
      "__cellhive-invocation.js": invocationSource(),
      "__cellhive-invocation-workers.js": `export * from 'cloudflare:workers'; import {waitUntil as nativeWaitUntil} from 'cloudflare:workers'; import {trackBackground} from '__cellhive-invocation.js'; export const waitUntil=p=>trackBackground(p,nativeWaitUntil);`,
    },
  };
  const entry = {
    template: workerCode, vars: spec.vars, bindings: spec.bindings,
    tailProps: tailOn ? { namespace: body.namespace, worker: body.worker, version: body.version || 0, tailKey } : null,
    lastUsed: Date.now(),
  };
  const loaded = getDispatchWorker(env, ctx, loaderId, entry);
  dispatchWorkers.set(loaderId, entry);
  scheduleDispatchSweep(env, ctx);
  return loaded;
}

// The native loader may evict a worker independently of dispatchWorkers.
// Keep only plain data in the map. Even retirement can invoke the loader
// factory again, so build all channels in the request performing the get.
function dispatchCode(env, ctx, entry) {
  return {
    ...entry.template,
    env: tenantEnv(env, ctx, entry.bindings, entry.vars),
    globalOutbound: env.OUTBOUND,
    ...(entry.tailProps ? { tails: [ctx.exports.TenantTail({ props: entry.tailProps })] } : {}),
  };
}

function getDispatchWorker(env, ctx, id, entry) {
  return checkedWorkerGet(env.LOADER, id, dispatchCode(env, ctx, entry), entry.vars, entry.bindings, "user");
}

function dispatchIdleMs(env) {
  const n = Math.floor(Number(env && env.CH_INTERNAL_IDLE_MS));
  return Number.isFinite(n) && n > 100 ? n : DISPATCH_IDLE_MS;
}

function scheduleDispatchSweep(env, ctx) {
  const now = Date.now();
  if (dispatchSweepInflight) return dispatchSweepInflight;
  if (now - dispatchSweptAt < DISPATCH_SWEEP_MS) return null;
  dispatchSweptAt = now;
  const p = (async () => {
    const idleMs = dispatchIdleMs(env);
    const retired = [];
    for (const [id, entry] of [...dispatchWorkers]) {
      if (Date.now() - entry.lastUsed <= (entry.idleMs || idleMs)) continue;
      dispatchWorkers.delete(id);
      // WorkerStub objects are request-bound. Reacquire the cached worker in
      // this request before calling its lifecycle entrypoint; calling retire
      // on a stub created by an earlier request fails with WorkerStubChannel.
      try {
        const current = env.LOADER.get(id, () => dispatchCode(env, ctx, entry));
        retired.push(current.getEntrypoint("CellHiveLifecycle").retire());
      } catch (e) {
        // Already aborted/unloaded.
      }
    }
    await Promise.allSettled(retired);
  })().finally(() => { dispatchSweepInflight = null; });
  dispatchSweepInflight = p;
  if (ctx && typeof ctx.waitUntil === "function") ctx.waitUntil(p.catch(() => {}));
  return p;
}

// --- cold-path caches -------------------------------------------------------
// workerLoader caches the loaded worker by id and does not re-run the getter on
// a hit, so bundle/spec fetches are cached here; without this every queue poll
// (interval 1s) would re-download the bundle. Bounded FIFO maps.
const BUNDLE_CACHE_MAX = 256;
const SPEC_CACHE_MAX = 64;
// A workerLoader entry survives forever unless its isolate is explicitly
// aborted. Queue/cron/service dispatch only uses a loaded worker briefly, so
// track the loader-owned descriptors and retire variants that have been idle
// for CH_INTERNAL_IDLE_MS. This mirrors do-runtime's loadedWorkers lifecycle.
const dispatchWorkers = new Map(); // loader id -> plain template, binding specs and idle metadata
let dispatchSweepInflight = null;
const DISPATCH_IDLE_MS = 10 * 60 * 1000;
// Workflows can legitimately run for a long time; do not reuse the short
// queue/cron idle window for their loaded worker.
const DISPATCH_WORKFLOW_IDLE_MS = 60 * 60 * 1000;
const DISPATCH_SWEEP_MS = 5000;
let dispatchSweptAt = 0;
const bundleCache = sourceCache(BUNDLE_CACHE_MAX, value => typeof value === "string" ? textWeight(value) : jsonWeight(value));
// Original and rewritten sources share one budget: an isolate must not hold two
// copies of a large immutable bundle. A rewritten hit is checked before the
// original is loaded, so steady-state dispatch never re-downloads.
const rewrittenCache = bundleCache;
const bundleInflight = new Map(); // bundle sha -> Promise (single-flight)
const specCache = new ByteLRU(SPEC_CACHE_MAX,8*1024*1024,jsonWeight);

function cachePut(map, key, val, max) {
  map.set(key, val);
}

async function loadSource(env, sha) {
  let src = bundleCache.get(sha);
  if (src !== undefined) return src;
  const running = bundleInflight.get(sha);
  if (running) return running; // single-flight: one fetch per sha
  const p = (async () => {
    try {
      const text = await fetchBundle(env, sha);
      return cacheSource(bundleCache, sha, text);
    } finally {
      bundleInflight.delete(sha);
    }
  })();
  bundleInflight.set(sha, p);
  return p;
}

// Rewrite imports after unpacking multipart source, relative to each module.
// The decoded modules and the raw source share the same bounded cache.
async function dispatchModules(env, sha, variant) {
  const key = sha + "~" + variant;
  const cached = rewrittenCache.get(key);
  if (cached !== undefined) return cached;
  const source = await loadSource(env, sha);
  const workflow = variant === "workflow";
  const platformModule = workflow ? "cellhive-workflow.js" : "__cellhive-invocation-workers.js";
  const imports = workflow ? ["cloudflare:workers", "cloudflare:workflows"] : ["cloudflare:workers"];
  const out = tenantModules(source, false, (code, name) => {
    const root = name ? "../".repeat(name.split("/").length) : "";
    const target = JSON.stringify(root + platformModule);
    for (const specifier of imports) {
      code = code.replaceAll('"' + specifier + '"', target).replaceAll("'" + specifier + "'", target);
    }
    return code;
  });
  return rewrittenCache.set(key, out);
}

// specFor resolves the binding spec + vars for a dispatch body. An explicit
// body.bindings wins (service dispatch carries the cell-agent-resolved spec);
// otherwise resolve metadata. Numeric versions alone are reusable after delete/
// recreate, so only a complete immutable identity is safe to cache.
async function specFor(env, body) {
  const hasVersion = Number.isSafeInteger(body.version) && body.version > 0;
  const pinned = hasVersion && body.bundle_sha && body.storage_id;
  const key = JSON.stringify([body.namespace, body.worker, body.version, body.bundle_sha, body.storage_id || ""]);
  let spec = pinned ? specCache.get(key) : undefined;
  if (spec === undefined) {
    spec = await fetchSpec(env, body.namespace, body.worker, body.version);
    // Explicit service specs can intentionally pin only a SHA, with no numeric
    // version; the active version's SHA is not authoritative for that request.
    if ((hasVersion && spec.version != null && body.version !== spec.version) ||
        ((hasVersion || body.bindings === undefined) && spec.bundle_sha && body.bundle_sha !== spec.bundle_sha) ||
        (body.storage_id && body.storage_id !== (spec.storage_id || ""))) {
      throw new Error("worker identity mismatch");
    }
    if (pinned && spec.ok !== false) cachePut(specCache, key, spec, SPEC_CACHE_MAX);
  }
  if (body.bindings !== undefined) {
    return {
      ...spec, bindings: body.bindings || {}, vars: body.vars || {},
      limits: body.limits || spec.limits,
      compat_date: body.compat_date || spec.compat_date,
      compat_flags: body.compat_flags || spec.compat_flags,
    };
  }
  return spec;
}

// fetchSpec fails open (worker loads without bindings) so a cell-agent hiccup
// cannot wedge dispatch; the next cold load retries.
async function fetchSpec(env, ns, worker, version) {
  let path = "/v1/internal/worker/bindings?ns=" + encodeURIComponent(ns) + "&worker=" + encodeURIComponent(worker);
  if (version !== undefined && version !== null) path += "&version=" + encodeURIComponent(version);
  try {
    const r = await fetch(env.CELL_URL + path, {
      headers: await internalHeaders(env.CELL_TOKEN),
    });
    if (!r.ok) return { ok: false, bindings: {}, vars: {} };
    const j = await r.json();
    return { ok: true, version: j.version, bundle_sha: j.bundle_sha, storage_id: j.storage_id || "", bindings: j.bindings || {}, vars: j.vars || {}, compat_date: j.compat_date, compat_flags: j.compat_flags, limits:j.limits };
  } catch (e) {
    return { ok: false, bindings: {}, vars: {} };
  }
}

async function readJSON(req) {
  try {
    return await req.json();
  } catch (e) {
    return { error: String(e) };
  }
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

function decodeBody(b64, contentType) {
  if (!b64) return "";
  let bytes;
  try {
    const raw = atob(b64);
    bytes = Uint8Array.from(raw, (ch) => ch.charCodeAt(0));
  } catch {
    return "";
  }
  const ct = String(contentType || "json").toLowerCase().split(";")[0].trim();
  if (ct === "v8") {
    try { return decode(JSON.parse(new TextDecoder().decode(bytes)).__cellhive_v8); } catch { return bytes; }
  }
  if (ct === "json" || ct === "application/json" || ct.endsWith("+json")) {
    const text = new TextDecoder().decode(bytes);
    try {
      return JSON.parse(text);
    } catch {
      return text;
    }
  }
  if (ct === "text" || ct === "" || ct.startsWith("text/")) return new TextDecoder().decode(bytes);
  return bytes;
}



function json(o, status) {
  return new Response(JSON.stringify(o), {
    status: status || 200,
    headers: { "content-type": "application/json" },
  });
}

const errorNamePattern = /^[A-Za-z][A-Za-z0-9_.-]{0,63}$/;
const errorBasenamePattern = /^[A-Za-z0-9_.-]{1,80}$/;

function safeErrorName(name) {
  try {
    if (typeof name === "string" && errorNamePattern.test(name)) return name;
  } catch {}
  return "Error";
}

function stackErrorName(stack) {
  try {
    const first = typeof stack === "string" ? stack.split("\n", 1)[0] : "";
    const i = first.indexOf(":");
    return i > 0 ? first.slice(0, i) : "";
  } catch {
    return "";
  }
}

function safeErrorFrame(stack) {
  try {
    if (typeof stack !== "string") return "";
    for (const raw of stack.split("\n")) {
      const line = raw.trim();
      if (!line.startsWith("at ")) continue;
      let location = line.slice(3).trim();
      if (location.endsWith(")")) {
        const open = location.lastIndexOf("(");
        if (open >= 0) location = location.slice(open + 1, -1).trim();
      }
      const match = /^(.*):([0-9]{1,6}):([0-9]{1,6})$/.exec(location);
      if (!match) continue;
      const lineNo = Number(match[2]);
      const colNo = Number(match[3]);
      if (lineNo < 1 || lineNo > 999999 || colNo < 1 || colNo > 999999) continue;
      let path = match[1];
      const stop = path.search(/[?#]/);
      if (stop >= 0) path = path.slice(0, stop);
      if (/^[A-Za-z][A-Za-z0-9+.-]*:\/\//.test(path) || path.startsWith("//")) {
        try {
          path = new URL(path.startsWith("//") ? "http:" + path : path).pathname;
        } catch {
          path = "";
        }
      }
      path = path.slice(Math.max(path.lastIndexOf("/"), path.lastIndexOf("\\")) + 1);
      if (!errorBasenamePattern.test(path)) continue;
      return path + ":" + lineNo + ":" + colNo;
    }
  } catch {}
  return "";
}

function errorDiagnostics(name, stack) {
  const out = { error_name: safeErrorName(name) };
  const frame = safeErrorFrame(stack);
  if (frame) out.error_frame = frame;
  return out;
}

function workerLoadFailure(error) {
  const body = budgetErrorBody(error);
  return body ? json(body, 500) : json({ error: "bundle_fetch_failed", message: String(error) }, 502);
}
