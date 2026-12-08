import assert from "node:assert/strict";
import test from "node:test";
import {SandboxContainer} from "./container.js";

test("container start is synchronous and exec waits for it", async () => {
  let finish;
  const start = new Promise(resolve => { finish = resolve; });
  let invoked = false;
  const container = new SandboxContainer({images:{sandbox:"image"}, transport:{
    call(path, payload) {
      assert.equal(path, "/start");
      assert.equal(payload.image, "image");
      return start;
    },
    exec(id) {
      assert.equal(id, "instance");
      invoked = true;
      return new Response(new Uint8Array([1,0,0,0,2,255,0, 3,0,0,0,4,0,0,0,9]));
    },
  }});
  assert.equal(container.running, false);
  assert.equal(container.start({image: container.images.sandbox}), undefined);
  assert.equal(container.running, true);
  const process = container.exec(["test"]);
  assert.equal(invoked, false);
  finish({id:"instance"});
  const result = await (await process).output();
  assert.deepEqual(new Uint8Array(result.stdout), new Uint8Array([255, 0]));
  assert.equal(result.stderr.byteLength, 0);
  assert.equal(result.exitCode, 9);
});

test("aborting exec cancels transport before the response arrives", async () => {
  const abort = new AbortController();
  const container = new SandboxContainer({id: "instance", transport: {
    async exec(id, options, input, cancellation) {
      assert.ok(cancellation, "transport needs a cancellation stream");
      const {done} = await cancellation.getReader().read();
      assert.ok(done);
      throw new Error("transport canceled");
    },
  }});
  const result = container.exec(["test"], {signal: abort.signal});
  await Promise.resolve();
  abort.abort();
  await assert.rejects(result, /transport canceled/);
});
