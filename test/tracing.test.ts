import { test } from "node:test";
import assert from "node:assert/strict";
import type { EachMessagePayload } from "kafkajs";
import { wrapEachMessage } from "../src/consume.js";
import { ACK } from "../src/outcome.js";
import { encodeWire } from "../src/wireFormat.js";

// The consumer path must use the strict traceparent parser from the resolved
// @sol-fab/obs package, not a stale 0.4.x copy that accepts all-zero ids and
// falls back to sampled on an invalid flags byte.

function payload(headers: Record<string, string>): EachMessagePayload {
  return { message: { value: encodeWire(1, { ok: true }), headers } } as unknown as EachMessagePayload;
}

async function traceContextFor(traceparent: string) {
  let seen: unknown = "not called";
  const wrapped = wrapEachMessage<{ ok: boolean }>({
    decode: (json) => json as { ok: boolean },
    decodeErrorCounter: { inc: () => {} },
    handler: async (ctx) => {
      seen = ctx.traceContext;
      return ACK;
    },
  });
  await wrapped(payload({ traceparent }));
  return seen;
}

test("wrapEachMessage: a valid unsampled traceparent reaches the handler", async () => {
  const context = await traceContextFor(
    "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00",
  );
  assert.deepEqual(context, {
    traceId: "4bf92f3577b34da6a3ce929d0e0e4736",
    spanId: "00f067aa0ba902b7",
    traceFlags: 0,
    isRemote: true,
  });
});

test("wrapEachMessage: the fixed parser rejects an all-zero trace id", async () => {
  const context = await traceContextFor(
    "00-00000000000000000000000000000000-00f067aa0ba902b7-01",
  );
  assert.equal(context, undefined);
});

test("wrapEachMessage: the fixed parser rejects an invalid flags byte", async () => {
  const context = await traceContextFor(
    "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-zz",
  );
  assert.equal(context, undefined);
});
