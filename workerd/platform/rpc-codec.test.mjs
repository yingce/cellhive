import assert from "node:assert/strict";
import test from "node:test";
import * as codec from "./rpc-codec.js";

test("DO RPC transfers bounded byte streams and Response bodies", async () => {
  const file = new Uint8Array([0, 0xff, 128]);
  const body = new Response(file).body;
  const args = codec.decode(await codec.encodeRPC([body, body]));
  assert.equal(args[0], args[1]);
  assert.deepEqual(new Uint8Array(await new Response(args[0]).arrayBuffer()), file);

  const response = new Response(file, {status: 201, headers: {"content-type": "application/octet-stream"}});
  const clone = codec.decode(await codec.encodeRPC(response));
  assert.equal(clone.status, 201);
  assert.equal(clone.headers.get("content-type"), "application/octet-stream");
  assert.deepEqual(new Uint8Array(await clone.arrayBuffer()), file);
});

test("DO RPC stops reading an oversized stream", async () => {
  let canceled = false;
  const stream = new ReadableStream({
    pull(controller) { controller.enqueue(new Uint8Array(1 << 20)); },
    cancel() { canceled = true; },
  });
  await assert.rejects(codec.encodeRPC(stream), {code: "do_rpc_body_too_large"});
  assert.equal(canceled, true);
});

test("the synchronous codec rejects streams and HTTP responses", () => {
  assert.throws(() => codec.encode(new Response("hi")), {code: "do_rpc_unsupported_value"});
});
