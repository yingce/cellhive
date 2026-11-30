import { readFileSync } from 'node:fs';
import vm from 'node:vm';
import assert from 'node:assert/strict';
import test from 'node:test';
const source = readFileSync(process.env.WORKFLOW_WRAPPER_SOURCE || new URL('./workflow-wrapper.js', import.meta.url), 'utf8');
function harness(bridge, clock = Date) {
  const c = vm.createContext({ Date: clock, JSON, btoa, atob, encodeURIComponent, decodeURIComponent, escape, unescape, setTimeout, clearTimeout });
  vm.runInContext('class SleepSignal {}; class StopSignal {}; class RetryStorageError extends Error {}; class WorkflowTimeoutError extends Error {}; class NonRetryableError extends Error {};'+source.slice(source.indexOf('function b64encode('),source.indexOf('// WorkflowEntrypoint receives'))+source.slice(source.indexOf('function call('), source.indexOf('async function finish(')),c);
  return c.makeStep(bridge,'i');
}
test('early redispatch of memoized sleep re-parks the current lease',async()=>{
  const wake=Date.now()+60000,calls=[];
  const step=harness({async workflowStep(op,params){calls.push({op,params});return {status:200,body:JSON.stringify(op==='step.get'?{found:true,result:btoa(JSON.stringify({wake_at_ms:wake}))}:{status:'running'})};}});
  await assert.rejects(step.sleep('nap',60000));
  assert.equal(calls.at(-1).op,'sleep');
  assert.equal(calls.at(-1).params.wake_at_ms,wake);
});
test('expired memoized sleep proceeds without extending the deadline',async()=>{
  const calls=[];
  const step=harness({async workflowStep(op){calls.push(op);return {status:200,body:JSON.stringify(op==='step.get'?{found:true,result:btoa(JSON.stringify({wake_at_ms:Date.now()-1}))}:{status:'running'})};}});
  await step.sleep('nap',60000);assert.deepEqual(calls,['state.get','step.get']);
});

test('early redispatch during retry backoff preserves the deadline and retry budget', async () => {
  let now = 1000;
  let callbacks = 0;
  let attempt = { attempts: 0 };
  const parks = [];
  class TestClock extends Date { static now() { return now; } }
  const bridge = {
    async workflowStep(op, params) {
      let body = {};
      switch (op) {
        case 'state.get': body = { status: 'running' }; break;
        case 'step.get': body = { found: false }; break;
        case 'attempt.get': body = attempt; break;
        case 'sleep':
          parks.push(params.wake_at_ms);
          if (params.attempts !== undefined) {
            attempt = { attempts: params.attempts, retry_at_ms: params.wake_at_ms };
          }
          break;
        case 'step.put':
        case 'attempt.delete': break;
        default: assert.fail('unexpected op ' + op);
      }
      return { status: 200, body: JSON.stringify(body) };
    },
  };
  const run = () => harness(bridge, TestClock).do('charge', { retries: { limit: 1, delay: 60 } }, () => {
    if (++callbacks === 1) throw new Error('transient');
    return 'ok';
  });
  await assert.rejects(run());
  assert.deepEqual(attempt, { attempts: 1, retry_at_ms: 61000 });
  now = 60999;
  await assert.rejects(run());
  assert.equal(callbacks, 1);
  assert.deepEqual(parks, [61000, 61000]);
  now = 61000;
  assert.equal(await run(), 'ok');
  assert.equal(callbacks, 2);
});

test('unavailable retry state prevents callback execution', async () => {
  let called = false;
  const step = harness({
    async workflowStep(op) {
      if (op === 'attempt.get') return { status: 503, body: '' };
      return { status: 200, body: JSON.stringify(op === 'step.get' ? { found: false } : { status: 'running' }) };
    },
  });
  await assert.rejects(step.do('charge', () => { called = true; }), /retry state unavailable/);
  assert.equal(called, false);
});
