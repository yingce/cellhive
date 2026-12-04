// Plain-data caches and lifecycle primitives; capabilities stay request-local.

// Source caches are intentionally conservative and per-isolate. 65 MiB of
// UTF-16 weight accepts 32 Mi-char bundles (64 MiB weight) plus key/rewrite
// headroom; internal dispatch shares one budget between original and rewritten
// sources. Larger but valid sources bypass the cache (and may be re-fetched);
// they are never rejected by cache admission.
export const SOURCE_CACHE_BYTES = 65 * 1024 * 1024;

// Count-bounded insertion-order LRU. Used for the DO object registry where the
// key count (not payload bytes) is the memory boundary.
export class CountLRU {
  constructor(max) {
    this.max = Math.max(1, Math.floor(max));
    this.m = new Map();
  }
  has(k) { return this.m.has(k); }
  get(k) {
    const v = this.m.get(k);
    if (v === undefined) return undefined;
    this.m.delete(k);
    this.m.set(k, v);
    return v;
  }
  set(k, v) {
    if (this.m.has(k)) this.m.delete(k);
    this.m.set(k, v);
    while (this.m.size > this.max) this.m.delete(this.m.keys().next().value);
    return v;
  }
  delete(k) { return this.m.delete(k); }
  keys() { return this.m.keys(); }
  values() { return this.m.values(); }
  get size() { return this.m.size; }
}

export class ByteLRU {
  constructor(max, maxBytes, sizeOf, maxEntry = maxBytes) {
    this.max=max; this.maxBytes=maxBytes; this.sizeOf=sizeOf; this.maxEntry=maxEntry;
    this.m=new Map(); this.weights=new Map(); this.bytes=0;
  }
  has(k){return this.m.has(k);}
  get(k){const v=this.m.get(k);if(v===undefined)return;this.m.delete(k);this.m.set(k,v);return v;}
  delete(k){if(!this.m.has(k))return false;this.bytes-=this.weights.get(k);this.weights.delete(k);return this.m.delete(k);}
  set(k,v){
    this.delete(k);const size=this.sizeOf(v)+k.length*2;
    if(!Number.isFinite(size)||size<0||size>this.maxEntry||size>this.maxBytes)return v;
    this.m.set(k,v);this.weights.set(k,size);this.bytes+=size;
    while(this.m.size>this.max||this.bytes>this.maxBytes)this.delete(this.m.keys().next().value);
    return v;
  }
}
export const textWeight = v => typeof v==='string' ? v.length*2 : 0;
export const jsonWeight = v => JSON.stringify(v).length*2;

export function sourceCache(max, sizeOf = textWeight) {
  return new ByteLRU(max, SOURCE_CACHE_BYTES, sizeOf, SOURCE_CACHE_BYTES);
}

// ByteLRU silently skips entries above maxEntry. Bundle admission must not
// turn a valid (deployable) source into a runtime failure, so an oversized
// source simply bypasses the bounded cache and is returned to the caller.
// Such large bundles may be re-fetched per load; that partial behavior is
// preferable to rejecting code the platform still accepts.
export function cacheSource(cache, key, value) {
  const weight = textWeight(value) + key.length * 2;
  if (!Number.isFinite(weight) || weight > SOURCE_CACHE_BYTES) return value;
  cache.set(key, value);
  return value;
}

export class Lifetime {
  constructor(){this.active=0;this.pinned=false;this.sockets=0;}
  hold(){this.active++;let held=true;return ()=>{if(held){held=false;this.active--;}};}
  idle(){return this.active===0&&!this.pinned;}
  background(p){const release=this.hold();return Promise.resolve(p).finally(release);}
  // A WebSocket keeps the isolate resident while it is live, not forever. Track
  // each accepted socket so close/error (whichever comes first) can clear the
  // pin and let retirement release the capacity reservation.
  pinSocket(ws,onDone=()=>{}){
    // A 101 without a usable socket must not pin the isolate forever.
    if(!ws||typeof ws.addEventListener!=="function"){onDone();return;}
    this.pinned=true;
    this.sockets++;
    let done=false;
    const release=()=>{
      if(done)return;
      done=true;
      this.sockets=Math.max(0,this.sockets-1);
      if(this.sockets===0)this.pinned=false;
      onDone();
    };
    try{
      ws.addEventListener("close",release);
      ws.addEventListener("error",release);
    }catch(e){release();}
  }
  context(ctx){
    // Preserve the actual native ExecutionContext identity: WorkerEntrypoint
    // constructors unwrap it and would lose a JS Proxy's waitUntil override.
    const original=ctx.waitUntil.bind(ctx);
    Object.defineProperty(ctx,'waitUntil',{value:p=>original(this.background(p)),configurable:true});
    return ctx;
  }
  // Bounded read-ahead for response bodies that are normally delivered whole
  // (JSON/text payloads): a fully consumed small body is returned as a
  // memory-backed Response, so the RPC boundary does not need a per-chunk JS
  // stream. Everything else (SSE, octet streams, bodies over the cap) keeps the
  // tracking wrapper, so the isolate is never retired while a response body is
  // still in flight. Buffering is bounded by BODY_BUFFER_CAP per response.
  static BODY_BUFFER_CAP = 128 * 1024;
  static SMALL_BODY_TYPE = /^(application\/json|application\/[a-z0-9.+-]*\+json|text\/plain)/i;
  static concatChunks(chunks){
    let total=0;for(const c of chunks)total+=c.byteLength;
    const out=new Uint8Array(total);let off=0;
    for(const c of chunks){out.set(c,off);off+=c.byteLength;}
    return out;
  }
  async response(res,onDone=()=>{}){
    if(res.webSocket||res.status===101){this.pinSocket(res.webSocket,onDone);return res;}
    if(!res.body){onDone();return res;}
    const release=this.hold();const reader=res.body.getReader();let finished=false;
    const finish=()=>{if(!finished){finished=true;release();onDone();}};
    const replay=(initial)=>{
      let pending=initial,pos=0;
      return new ReadableStream({
        async pull(c){try{
          if(pending&&pos<pending.length){c.enqueue(pending[pos++]);if(pos===pending.length)pending=null;return;}
          const r=await reader.read();if(r.done){finish();c.close();}else c.enqueue(r.value);
        }catch(e){finish();c.error(e);}},
        async cancel(reason){try{await reader.cancel(reason);}finally{finish();}},
      },{highWaterMark:0});
    };
    const contentType=String(res.headers.get("content-type")||"").toLowerCase();
    if(Lifetime.SMALL_BODY_TYPE.test(contentType)){
      const chunks=[];let total=0,oversize=false;
      try{
        for(;;){
          const r=await reader.read();
          if(r.done)break;
          if(!(r.value instanceof Uint8Array)){oversize=true;break;}
          chunks.push(r.value);total+=r.value.byteLength;
          if(total>Lifetime.BODY_BUFFER_CAP){oversize=true;break;}
        }
      }catch(e){finish();throw e;}
      if(!oversize){
        finish();
        if(chunks.length===0)return new Response(null,{status:res.status,statusText:res.statusText,headers:res.headers});
        const body=chunks.length===1?chunks[0]:Lifetime.concatChunks(chunks);
        return new Response(body,{status:res.status,statusText:res.statusText,headers:res.headers});
      }
      return new Response(replay(chunks),{status:res.status,statusText:res.statusText,headers:res.headers});
    }
    return new Response(replay(null),{status:res.status,statusText:res.statusText,headers:res.headers});
  }
}

export class RuntimeCapacity {
  constructor(max,maxBytes){this.max=max;this.maxBytes=maxBytes;this.entries=new Map();this.bytes=0;}
  reserve(key,bytes){
    if(this.entries.has(key))return true;
    if(this.entries.size>=this.max||this.bytes+bytes>this.maxBytes)return false;
    this.entries.set(key,bytes);this.bytes+=bytes;return true;
  }
  release(key){const n=this.entries.get(key);if(n!==undefined){this.bytes-=n;this.entries.delete(key);}}
}

export const LOOPBACK_ENTRYPOINT_SOURCE = `
  import {WorkerEntrypoint} from "cloudflare:workers";
  export function withLoopbackContext(entrypoint, prepare, wrapMethod) {
    if (typeof entrypoint !== "function" || !(entrypoint.prototype instanceof WorkerEntrypoint)) return entrypoint ?? {};
    class Loopback extends entrypoint {
      constructor(ctx, env) {
        prepare(ctx);
        super(ctx, env);
      }
    }
    if (wrapMethod) {
      const seen = new Set(["constructor", "fetch", "connect"]);
      for (let proto = entrypoint.prototype; proto && proto !== WorkerEntrypoint.prototype; proto = Object.getPrototypeOf(proto)) {
        for (const [name, descriptor] of Object.entries(Object.getOwnPropertyDescriptors(proto))) {
          if (seen.has(name)) continue;
          seen.add(name);
          if (typeof descriptor.value === "function") {
            Object.defineProperty(Loopback.prototype, name, {...descriptor, value: wrapMethod(descriptor.value)});
          }
        }
      }
    }
    return Loopback;
  }
`;

// This source runs INSIDE the dynamic Worker. Never call abortIsolate in the
// static platform host. Nonces are incarnation identifiers, not credentials.
export function managedModules(code, target, nonce, specs = {}, failureAttributes = () => ({}), tailKey = ""){
  const main=code.mainModule;
  return {
    '__cellhive-state.js': `export ${Lifetime.toString()}; export const life=new Lifetime(); globalThis.__cellhiveLife=life; ${tailKey ? "export const tailDebug=console.debug.bind(console);" : ""}`,
    '__cellhive-quota.js': quotaSource(code.limits?.subRequests, specs),
    '__cellhive-loopback.js': LOOPBACK_ENTRYPOINT_SOURCE,
    '__cellhive-workers.js': `export * from 'cloudflare:workers'; import {waitUntil as original} from 'cloudflare:workers'; import {life} from '__cellhive-state.js'; export const waitUntil=p=>original(life.background(p));`,
    '__cellhive-managed.js': `
      import {WorkerEntrypoint,abortIsolate} from 'cloudflare:workers';
      import {runInvocation} from '__cellhive-quota.js';
      import {life${tailKey ? ',tailDebug' : ''}} from '__cellhive-state.js';
      import {withLoopbackContext} from '__cellhive-loopback.js';
      import * as target from ${JSON.stringify(main)};
      export default withLoopbackContext(target.default, ctx => life.context(ctx));
      const nonce=${JSON.stringify(nonce)};
      const failureAttributes=${failureAttributes.toString()};
      const diagnosticHeader='x-cellhive-invocation-failure';
      const failure=(stage,error,origin)=>{
        const diagnostics=failureAttributes(stage,error,500,origin);
        ${tailKey ? `if(origin==='user_function'){
          tailDebug('__cellhive_fetch_throw_v1__',${JSON.stringify(tailKey)},
            diagnostics['cellhive.error_name'] || 'Error',diagnostics['cellhive.error'],diagnostics['cellhive.error_frame']);
        }` : ''}
        return new Response(String(error),{status:500,headers:{
          [diagnosticHeader]:encodeURIComponent(JSON.stringify(diagnostics))
        }});
      };
      function cleanResponse(res){
        if(!res.headers.has(diagnosticHeader))return res;
        const headers=new Headers(res.headers);headers.delete(diagnosticHeader);
        return new Response(res.body,{status:res.status,statusText:res.statusText,headers,...(res.webSocket?{webSocket:res.webSocket}:{})});
      }
      export class CellHiveManagedFetch extends WorkerEntrypoint {
        async fetch(req){
          const release=life.hold();
          try{
            const ctx=life.context(this.ctx), T=target[${JSON.stringify(target)}];
            let res, captured=null;
            const onFailure=error=>{captured={error};return new Response(String(error),{status:500});};
            try {
              res=await runInvocation(async()=>{
                ${target === 'CellHiveHost' ? `const handler=new T(ctx,this.env);
                return handler.fetch(req,this.env,ctx,onFailure);` : `try {
                  const handler=typeof T==='function'?new T(ctx,this.env):T;
                  return await handler.fetch(req,this.env,ctx);
                }catch(error){return onFailure(error);}`}
              });
            } catch(error) {return failure('handler',error,'platform');}
            if(captured!==null)return failure('handler',captured.error,'user_function');
            try {return await life.response(cleanResponse(res));}
            catch(error){return failure('response_processing',error,'');}
          }catch(error){return failure('handler',error,'platform');}
          finally{release();}
        }
      }
      export class CellHiveLifecycle extends WorkerEntrypoint {
        status(){return {nonce,idle:life.idle(),pinned:life.pinned,sockets:life.sockets};}
        retire(expected){if(expected!==nonce||!life.idle())return false;abortIsolate('cellhive: retired');}
      }
    `,
  };
}

export function quotaSource(max, specs) {
  if (!max) return 'export const runInvocation=fn=>fn();';
  return `
    import {AsyncLocalStorage} from 'node:async_hooks';
    import {env} from 'cloudflare:workers';
    const contexts=new AsyncLocalStorage(), limit=${JSON.stringify(max)};
    function consume(){const state=contexts.getStore();if(!state)return;if(++state.count>limit){const e=new Error('subrequest limit exceeded');e.code='subrequest_limit_exceeded';throw e;}}
    const fetchOriginal=globalThis.fetch.bind(globalThis);
    globalThis.fetch=(...args)=>{consume();return fetchOriginal(...args);};
    const localMethods=new Set(['prepare','bind','get','getByName','idFromName','idFromString','newUniqueId','resumeMultipartUpload']);
    function wrap(value,kind){
      if(!value||typeof value!=='object')return value;
      return new Proxy(value,{get(target,key){
        if(key==='then')return undefined;
        const v=Reflect.get(target,key,target);
        if(typeof v!=='function')return v;
        return (...args)=>{
          const method=key==='traceCall'?args[0]:key;
          const local=(kind==='d1'&&(method==='prepare'||method==='bind'))||(kind==='do'&&localMethods.has(method))||(kind==='workflow'&&method==='get')||(kind==='r2'&&method==='resumeMultipartUpload');
          if(!local)consume();
          // RPC stubs expose arbitrary method names; reading apply from a
          // stub attempts a remote RPC call instead of invoking the function.
          // Reflect.apply invokes the callable without touching that property.
          const result=Reflect.apply(v,target,args);
          if(local&&result&&typeof result.then==='function')return result.then(x=>wrap(x,kind));
          if(local)return wrap(result,kind);
          return result;
        };
      }});
    }
    const specs=${JSON.stringify(Object.fromEntries(Object.entries(specs).map(([k,v])=>[k,v.kind])))};
    for(const [name,kind] of Object.entries(specs))if(env[name])Object.defineProperty(env,name,{value:wrap(env[name],kind),writable:true,configurable:true,enumerable:true});
    export const runInvocation=fn=>contexts.run({count:0},fn);
  `;
}

// Executed inside the tenant isolate. AsyncLocalStorage associates console
// output with overlapping asynchronous Queue/Cron invocations, never a mutable
// module-global current invocation. No platform credentials enter this module.
export function invocationSource() {
  return `
    import { AsyncLocalStorage } from 'node:async_hooks';
    const contexts = new AsyncLocalStorage();
    // Capture the native sink before tenant module evaluation can replace
    // console methods. Only the wrapper owns the per-loaded-worker Tail key.
    export const dispatchDebug = console.debug.bind(console);
    export function trackBackground(p,delegate) {
      const state=contexts.getStore(), promise=Promise.resolve(p);
      if(state){if(state.background.length>=256)throw new Error('too many invocation background tasks');state.background.push(promise);}
      return delegate(promise);
    }
    function render(value) {
      if (typeof value === 'string') return value;
      try { return JSON.stringify(value, (_key,v)=>typeof v==='bigint'?String(v)+'n':v) ?? String(value); }
      catch { try { return String(value); } catch { return '[unprintable]'; } }
    }
    for (const level of ['log','info','warn','error','debug','trace','assert']) {
      const original = typeof console[level]==='function' ? console[level].bind(console) : ()=>{};
      console[level] = (...args) => {
        const state=contexts.getStore();
        if (state && (level!=='assert'||!args[0])) {
          let message=(level==='assert'?args.slice(1):args).map(render).join(' ');
          const remaining=Math.max(0,8192-state.chars);
          if(state.logs.length>=256||remaining===0) state.truncated=true;
          else {
            if(message.length>remaining){message=message.slice(0,remaining);state.truncated=true;}
            state.chars+=message.length;
            state.logs.push({level,message,at_ms:Date.now()});
          }
        }
        return original(...args);
      };
    }
    function invocationState() {
      return {logs:[],truncated:false,chars:0,background:[]};
    }
    async function drainBackground(background, settle) {
      for(let i=0;i<background.length;){
        const pending=background.slice(i);
        i=background.length;
        if(settle) await Promise.allSettled(pending);
        else await Promise.all(pending);
      }
    }
    export function prepareLoopbackContext(ctx) {
      const original=ctx.waitUntil.bind(ctx);
      Object.defineProperty(ctx,'waitUntil',{configurable:true,value:p=>trackBackground(p,original)});
      return original;
    }
    export function drainLoopbackMethod(method) {
      return function(...args) {
        // Native loopback RPC starts a separate execution context. A local
        // call to another method on this instance already has a task list.
        if(contexts.getStore()) return Reflect.apply(method,this,args);
        const state=invocationState();
        return contexts.run(state,async()=>{
          try {
            const value=await Reflect.apply(method,this,args);
            await drainBackground(state.background,false);
            return value;
          } catch(error) {
            await drainBackground(state.background,true);
            throw error;
          }
        });
      };
    }
    export async function loggedInvocation(fn,ctx) {
      const state=invocationState();
      return contexts.run(state,async()=>{
        const background=state.background;
        const original=prepareLoopbackContext(ctx);
        try {
          const value=await fn();
          await drainBackground(background,false);
          return {value,logs:state.logs,logs_truncated:state.truncated};
        }
        catch(error) {
          await drainBackground(background,true);
          let message,stack='';try{message=String(error);}catch{message='[unprintable exception]';}
          try{if(error&&typeof error.stack==='string')stack=error.stack.slice(0,4096);}catch{}
          return {error:message.slice(0,2048),error_stack:stack,logs:state.logs,logs_truncated:state.truncated};
        }
        finally {Object.defineProperty(ctx,'waitUntil',{configurable:true,value:original});}
      });
    }
  `;
}

// Install quota on raw RPC stubs before constructing local facades.
// Evaluate before tenant.js so module-scope captures of imported env bindings
// receive the local stream/trace facades too. Keep the static generator in sync.
export const BINDING_INIT_SOURCE = 'import "__cellhive-quota.js"; import { env } from "cloudflare:workers"; import { prepareBindingEnv } from "facades.js"; prepareBindingEnv(env, __cellhivePlatform);';
function installDefaultImageCache() {
  const entries = new Map();
  const maxEntry = 512 * 1024;
  const maxBytes = 2 * 1024 * 1024;
  let used = 0;
  let pending = 0;
  function drop(key) {
    const entry = entries.get(key);
    if (!entry) return false;
    entries.delete(key);
    used -= entry.size;
    return true;
  }
  function cacheKey(input) {
    const req = input instanceof Request ? input : new Request(input);
    if (req.method !== "GET" || ["authorization", "range", "if-none-match", "if-modified-since",
      "if-match", "if-unmodified-since", "cache-control"].some(name => req.headers.has(name))) return;
    const url = new URL(req.url);
    url.hash = "";
    if (url.protocol === "http:" || url.protocol === "https:") return url.href;
  }
  const fallback = {
    async match(input) {
      const key = cacheKey(input);
      const entry = entries.get(key);
      if (!entry) return;
      if (entry.expiry <= Date.now()) {
        drop(key);
        return;
      }
      entries.delete(key);
      entries.set(key, entry);
      return new Response(entry.body, { headers: entry.headers });
    },
    async put(input, response) {
      const key = cacheKey(input);
      if (!key || response.status !== 200 || response.headers.has("vary") || response.headers.has("set-cookie")) return;
      const control = response.headers.get("cache-control") || "";
      const directives = control.match(/(?:[^",]|"(?:[^"\\]|\\.)*")+/g) || [];
      const ages = new Map();
      for (const directive of directives) {
        const separator = directive.indexOf("=");
        const name = (separator === -1 ? directive : directive.slice(0, separator)).trim().toLowerCase();
        if (name === "private" || name === "no-cache" || name === "no-store") return;
        if (name !== "max-age" && name !== "s-maxage") continue;
        if (ages.has(name)) return;
        ages.set(name, separator === -1 ? "" : directive.slice(separator + 1).trim());
      }
      const maxAge = /^(?:"(\d+)"|(\d+))$/.exec(ages.get("s-maxage") ?? ages.get("max-age") ?? "");
      if (!maxAge) return;
      const ttl = Math.min(3600, Number(maxAge[1] ?? maxAge[2])) - Math.max(0, Number(response.headers.get("age") || 0));
      if (!(ttl > 0)) return;
      const headers = [...response.headers];
      let size = 2 * (key.length + headers.reduce((n, [k, v]) => n + k.length + v.length, 0));
      if (size > maxEntry || pending >= 4) return;
      const blocks = [];
      if (response.body) {
        const reader = response.body.getReader();
        pending++;
        try {
          for (;;) {
            const { done, value } = await reader.read();
            if (done) break;
            size += value.byteLength;
            if (size > maxEntry) {
              await reader.cancel();
              return;
            }
            blocks.push(value);
          }
        } finally {
          reader.releaseLock();
          pending--;
        }
      }
      drop(key);
      while (used + size > maxBytes || entries.size >= 128) drop(entries.keys().next().value);
      entries.set(key, { body: new Blob(blocks), headers, expiry: Date.now() + ttl * 1000, size });
      used += size;
    },
    async delete(input) {
      return drop(cacheKey(input));
    },
  };
  Object.defineProperty(caches, "default", { value: fallback, configurable: true, enumerable: true });
}

// Keep uploaded module names separate from the platform's generated modules.
export function tenantModules(source, imageCache = false, transform = code => code) {
  const prelude = imageCache ? 'import "./__cellhive-image-cache.js";\n' : "";
  const modules = imageCache ? { "__cellhive-image-cache.js": `(${installDefaultImageCache.toString()})();` } : {};
  const prefix = "// cellhive multipart bundle v1\n";
  if (!source.startsWith(prefix)) {
    modules["tenant.js"] = prelude + transform(source, "");
    return modules;
  }
  const bundle = JSON.parse(source.slice(prefix.length));
  const validPath = name => typeof name === "string" &&
    !/[\\:\x00\r\n]/.test(name) && name.split("/").every(part => part && part !== "." && part !== "..");
  if (!validPath(bundle.main) || !Object.hasOwn(bundle.modules, bundle.main)) {
    throw new Error("Invalid tenant entry module");
  }
  for (const [name, code] of Object.entries(bundle.modules)) {
    if (!validPath(name) || typeof code !== "string") throw new Error("Invalid tenant module");
    modules["__cellhive-tenant/" + name] = { js: transform(code, name) };
  }
  const entry = JSON.stringify("./__cellhive-tenant/" + bundle.main);
  modules["tenant.js"] = prelude + `import * as tenant from ${entry}; export * from ${entry}; export default tenant.default;`;
  return modules;
}
