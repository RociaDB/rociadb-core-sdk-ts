import assert from "node:assert/strict";
import test from "node:test";
import {
  DEFAULT_CONNECT_TIMEOUT_MS,
  decodeDocumentPage,
  endpointFromHost,
  nextPaginationCursor,
  RociaDbBuilder,
} from "../client.js";
import { RociaDbError } from "../errors.js";
import { delayCeiling, fullJitter, resolveRetryPolicy, shouldRetry } from "../retry.js";

function isConfig(error: unknown): boolean {
  assert.ok(error instanceof RociaDbError);
  assert.equal(error.kind, "config", error.message);
  return true;
}

test("endpointFromHost: scheme selects TLS, and a default port is filled back in", () => {
  assert.deepEqual(endpointFromHost("https://db.example.com"), { address: "db.example.com:443", tls: true });
  assert.deepEqual(endpointFromHost("https://db.example.com:443"), { address: "db.example.com:443", tls: true });
  assert.deepEqual(endpointFromHost("http://db.example.com:80"), { address: "db.example.com:80", tls: false });
  assert.deepEqual(endpointFromHost("http://127.0.0.1:50051"), { address: "127.0.0.1:50051", tls: false });
  assert.deepEqual(endpointFromHost("http://127.0.0.1:50051/"), { address: "127.0.0.1:50051", tls: false });
  assert.deepEqual(endpointFromHost("localhost:50051"), { address: "localhost:50051", tls: false });
  assert.deepEqual(endpointFromHost("http://[::1]:50051"), { address: "[::1]:50051", tls: false });
});

test("endpointFromHost: a path, query, fragment, credentials or other scheme is kind config", () => {
  for (const host of [
    "http://127.0.0.1:50051/v1",
    "http://127.0.0.1:50051?debug=1",
    "http://127.0.0.1:50051?",
    "http://127.0.0.1:50051#note",
    "http://user:pass@127.0.0.1:50051",
    "ftp://127.0.0.1:21",
    "http://",
    "http://exa mple.com",
  ]) {
    assert.throws(() => endpointFromHost(host), isConfig, host);
  }
});

test("the connect timeout defaults to 10 s, as in the Rust SDK", () => {
  assert.equal(DEFAULT_CONNECT_TIMEOUT_MS, 10_000);
});

test("builder setters store without validating and chain; build() validates", async () => {
  const builder = new RociaDbBuilder();
  assert.equal(builder.host("http://x:1"), builder);
  assert.equal(builder.connectTimeout(0), builder);
  assert.equal(builder.requestTimeout(-5), builder);
  assert.equal(builder.maxFileBytes(0), builder);
  assert.equal(builder.disableAuth(), builder);
  await assert.rejects(builder.build(), isConfig);
  await assert.rejects(new RociaDbBuilder().disableAuth().maxDecodingMessageSize(0).build(), isConfig);
  await assert.rejects(new RociaDbBuilder().disableAuth().http2KeepAlive(0, 1).build(), isConfig);
});

test("decodeDocumentPage: decodes items, pairs ids, and maps the cursor", () => {
  const page = decodeDocumentPage<{ n: number }>(
    { json: [Buffer.from('{"n":1}'), Buffer.from('{"n":2}')], ids: ["a", "b"], total_count: "7", page: { next_cursor: "c" } },
    "listed documents",
  );
  assert.deepEqual(page, { items: [{ n: 1 }, { n: 2 }], ids: ["a", "b"], totalCount: 7n, nextCursor: "c" });
  const last = decodeDocumentPage({ json: [], ids: [], total_count: "0", page: { next_cursor: "" } }, "listed documents");
  assert.equal(last.nextCursor, undefined);
});

test("decodeDocumentPage: ids that do not pair are refused; an empty list means an old server", () => {
  assert.deepEqual(
    decodeDocumentPage({ json: [Buffer.from("1")], ids: [], total_count: "1" }, "listed documents").ids,
    [],
  );
  assert.throws(
    () => decodeDocumentPage({ json: [Buffer.from("1"), Buffer.from("2")], ids: ["a"], total_count: "2" }, "listed documents"),
    (error: unknown) => {
      assert.ok(error instanceof RociaDbError);
      assert.equal(error.kind, "decode");
      assert.match(error.message, /1 ids for 2 documents/);
      return true;
    },
  );
});

test("decodeDocumentPage: a bad item is named by its index", () => {
  assert.throws(
    () => decodeDocumentPage({ json: [Buffer.from("1"), Buffer.from("{")], ids: [], total_count: "2" }, "search results"),
    (error: unknown) => {
      assert.ok(error instanceof RociaDbError);
      assert.equal(error.kind, "decode");
      assert.match(error.message, /^failed to decode search results: item 1: /);
      return true;
    },
  );
});

test("nextPaginationCursor: stops on an absent cursor or on any cycle", () => {
  assert.equal(nextPaginationCursor(new Set(), "a"), "a");
  assert.equal(nextPaginationCursor(new Set(), undefined), undefined);
  assert.equal(nextPaginationCursor(new Set(["a", "b"]), "a"), undefined);
});

test("RetryPolicy defaults and exponential delay ceilings", () => {
  const policy = resolveRetryPolicy();
  assert.deepEqual(policy, { maxAttempts: 3, baseDelayMs: 100, maxDelayMs: 2_000, retryUnavailable: false });
  assert.deepEqual([0, 1, 2, 3, 4, 5, 100].map((retry) => delayCeiling(policy, retry)), [100, 200, 400, 800, 1_600, 2_000, 2_000]);
  assert.equal(resolveRetryPolicy({ maxAttempts: 0 }).maxAttempts, 1);
  for (let index = 0; index < 100; index += 1) {
    const delay = fullJitter(50);
    assert.ok(delay >= 0 && delay <= 50);
  }
  assert.equal(fullJitter(0), 0);
});

test("shouldRetry: ABORTED always, UNAVAILABLE only when enabled, nothing else", () => {
  const aborted = new RociaDbError("x", { kind: "status", code: 10 });
  const unavailable = new RociaDbError("x", { kind: "status", code: 14 });
  const notFound = new RociaDbError("x", { kind: "status", code: 5 });
  const policy = resolveRetryPolicy();
  const withUnavailable = resolveRetryPolicy({ retryUnavailable: true });
  assert.equal(shouldRetry(policy, aborted), true);
  assert.equal(shouldRetry(policy, unavailable), false);
  assert.equal(shouldRetry(withUnavailable, unavailable), true);
  assert.equal(shouldRetry(withUnavailable, notFound), false);
  assert.equal(shouldRetry(policy, new Error("plain")), false);
});
