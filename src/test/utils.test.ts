import type { Metadata, ServiceError } from "@grpc/grpc-js";
import assert from "node:assert/strict";
import test from "node:test";
import { unaryCall } from "../client.js";
import { RociaDbError } from "../errors.js";
import {
  DEFAULT_PAGE_SIZE,
  decodeJson,
  encodeJson,
  groupPreservingOrder,
  mapConcurrent,
  nonEmpty,
  pageRequest,
  parseUint64,
  rpcError,
} from "../utils.js";

test("JSON helpers preserve structured values", () => {
  const value = { id: "sku-1", active: true, tags: ["one", "two"] };
  assert.deepEqual(decodeJson(encodeJson(value, "document json"), "document"), value);
});

test("encodeJson: an unserializable value is kind encode, naming the context", () => {
  const circular: Record<string, unknown> = {};
  circular.self = circular;
  assert.throws(
    () => encodeJson(circular, "document json"),
    (error: unknown) => {
      assert.ok(error instanceof RociaDbError);
      assert.equal(error.kind, "encode");
      assert.equal(error.context, "document json");
      assert.match(error.message, /^failed to encode document json: /);
      return true;
    },
  );
  // JSON.stringify returns undefined for these rather than throwing.
  for (const value of [undefined, () => 1, Symbol("s")]) {
    assert.throws(() => encodeJson(value, "node json"), (error: unknown) => (error as RociaDbError).kind === "encode");
  }
});

test("decodeJson: malformed bytes are kind decode, naming the context", () => {
  assert.throws(
    () => decodeJson(Buffer.from("not json"), "document"),
    (error: unknown) => {
      assert.ok(error instanceof RociaDbError);
      assert.equal(error.kind, "decode");
      assert.equal(error.context, "document");
      assert.match(error.message, /^failed to decode document: /);
      return true;
    },
  );
});

test("an empty pagination cursor means no further page", () => {
  assert.equal(nonEmpty(""), undefined);
  assert.equal(nonEmpty(undefined), undefined);
  assert.equal(nonEmpty("next"), "next");
});

test("pageRequest: no limit sends the SDK default of 20 explicitly, and passes the cursor through", () => {
  assert.equal(DEFAULT_PAGE_SIZE, 20);
  assert.deepEqual(pageRequest(undefined, undefined), { limit: 20, cursor: "" });
  assert.deepEqual(pageRequest(7, "abc"), { limit: 7, cursor: "abc" });
});

test("pageRequest: zero, negative, fractional and out-of-uint32 limits are kind validation", () => {
  for (const limit of [0, -1, 1.5, Number.NaN, 2 ** 32]) {
    assert.throws(() => pageRequest(limit, undefined), (error: unknown) => {
      assert.ok(error instanceof RociaDbError);
      assert.equal(error.kind, "validation");
      return true;
    });
  }
});

test("pageRequest: the server's 200 max-page-size is not duplicated client-side", () => {
  assert.equal(pageRequest(10_000, undefined).limit, 10_000);
});

test("parseUint64 keeps the full uint64 range, and a bad value is kind decode", () => {
  assert.equal(parseUint64("18446744073709551615", "count"), 18_446_744_073_709_551_615n);
  assert.throws(() => parseUint64("nope", "file size"), (error: unknown) => {
    assert.ok(error instanceof RociaDbError);
    assert.equal(error.kind, "decode");
    assert.match(error.message, /file size/);
    return true;
  });
});

test("rpcError: carries the operation, code, details and the server's reason trailer", () => {
  const serviceError = {
    code: 16,
    details: "token expired",
    metadata: { get: (key: string) => (key === "reason" ? ["unauthenticated"] : []) },
  };
  const error = rpcError("failed to load document", serviceError);
  assert.equal(error.kind, "status");
  assert.equal(error.operation, "failed to load document");
  assert.equal(error.message, "failed to load document: token expired");
  assert.equal(error.code, 16);
  assert.equal(error.reason, "unauthenticated");
  assert.ok(error.isUnauthenticated());
  assert.equal(error.isPermissionDenied(), false);
});

test("rpcError: survives a null, undefined or plain-Error cause", () => {
  for (const cause of [null, undefined, new Error("socket hang up")]) {
    const error = rpcError("failed to upload file", cause);
    assert.equal(error.kind, "status");
    assert.equal(error.code, undefined);
    assert.equal(error.reason, undefined);
  }
});

test("RociaDbError predicates match their codes", () => {
  const cases: [number, keyof RociaDbError][] = [
    [16, "isUnauthenticated"],
    [7, "isPermissionDenied"],
    [6, "isAlreadyExists"],
    [10, "isAborted"],
    [5, "isNotFound"],
    [3, "isInvalidArgument"],
  ];
  for (const [code, predicate] of cases) {
    const error = new RociaDbError("x", { kind: "status", code });
    for (const [, other] of cases) {
      assert.equal((error[other] as () => boolean).call(error), other === predicate, `${String(other)} for code ${code}`);
    }
  }
  const validation = new RociaDbError("x", { kind: "validation" });
  assert.equal(validation.isNotFound(), false);
  assert.ok(validation instanceof Error);
  assert.equal(validation.name, "RociaDbError");
});

test("mapConcurrent preserves input order", async () => {
  assert.deepEqual(await mapConcurrent([3, 1, 2], 2, async (value) => value * 2), [6, 2, 4]);
});

test("mapConcurrent stops scheduling as soon as one item fails and cancels the rest", async () => {
  const started: number[] = [];
  const aborted: number[] = [];
  await assert.rejects(
    mapConcurrent(Array.from({ length: 20 }, (_, index) => index), 4, async (value, index, signal) => {
      started.push(index);
      if (index === 1) throw new Error("boom");
      await new Promise<void>((resolve, reject) => {
        signal.addEventListener("abort", () => {
          aborted.push(index);
          reject(new Error("cancelled"));
        });
        setTimeout(resolve, 1_000);
      });
      return value;
    }),
    /boom/,
  );
  assert.deepEqual(started, [0, 1, 2, 3]);
  assert.deepEqual(aborted.sort(), [0, 2, 3]);
});

test("groupPreservingOrder keeps each key's items in order", () => {
  assert.deepEqual(
    groupPreservingOrder(["a1", "b1", "a2", "c1", "a3"], (item) => item[0]!),
    [["a1", "a2", "a3"], ["b1"], ["c1"]],
  );
});

type Callback = (error: ServiceError | null, response?: unknown) => void;

test("unaryCall: an already-aborted signal rejects without calling the method", async () => {
  const controller = new AbortController();
  controller.abort();
  let called = false;
  const method = (_request: unknown, _metadata: Metadata, _options: unknown, _callback: Callback) => {
    called = true;
    return undefined as never;
  };
  await assert.rejects(unaryCall("failed to upsert node", method, {}, {} as Metadata, {}, controller.signal), (error: unknown) => {
    assert.ok(error instanceof RociaDbError);
    assert.equal(error.kind, "status");
    return true;
  });
  assert.equal(called, false);
});

test("unaryCall: aborting mid-flight cancels the call; call options are passed through", async () => {
  let cancels = 0;
  let deliver: Callback | undefined;
  let seenOptions: unknown;
  const controller = new AbortController();
  const method = (_request: unknown, _metadata: Metadata, options: unknown, callback: Callback) => {
    seenOptions = options;
    deliver = callback;
    return { cancel: () => void (cancels += 1) } as never;
  };
  const pending = unaryCall("failed to load node", method, {}, {} as Metadata, { deadline: 123 }, controller.signal);
  controller.abort();
  assert.equal(cancels, 1);
  assert.deepEqual(seenOptions, { deadline: 123 });
  deliver?.({ code: 1, details: "Cancelled" } as ServiceError);
  await assert.rejects(pending, (error: unknown) => (error as RociaDbError).code === 1);
});
