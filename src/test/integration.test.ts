/**
 * Integration tests: the real client path — builder, channel, auth metadata, generated
 * clients, the unary helper, JSON decoding, the streaming paths — against the in-process
 * server and mock identity provider in `support/`.
 */
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { PassThrough, Writable } from "node:stream";
import { after, before, beforeEach, describe, test } from "node:test";
import * as grpc from "@grpc/grpc-js";
import { RociaDbBuilder, RociaDbClient, RociaDbError, UPLOAD_CHUNK_BYTES } from "../index.js";
import { FakeRociaDb } from "./support/server.js";
import { MockIdp } from "./support/idp.js";

const T = "tenant-1";

function sha256(bytes: Uint8Array): Uint8Array {
  return createHash("sha256").update(bytes).digest();
}

function patterned(size: number): Buffer {
  const bytes = Buffer.alloc(size);
  for (let index = 0; index < size; index += 1) bytes[index] = (index * 31 + 7) % 251;
  return bytes;
}

async function* pieces(bytes: Uint8Array, size: number): AsyncGenerator<Uint8Array> {
  for (let offset = 0; offset < bytes.byteLength; offset += size) yield bytes.subarray(offset, offset + size);
}

function isKind(kind: RociaDbError["kind"]) {
  return (error: unknown): boolean => {
    assert.ok(error instanceof RociaDbError, `expected a RociaDbError, got ${String(error)}`);
    assert.equal(error.kind, kind, error.message);
    return true;
  };
}

describe("without auth", () => {
  const server = new FakeRociaDb();
  let client: RociaDbClient;

  before(async () => {
    await server.start();
    client = await new RociaDbBuilder().host(server.address).disableAuth().build();
  });
  after(async () => {
    client.close();
    await server.stop();
  });

  describe("documents", () => {
    test("putDocument / getDocument round-trip, with a generated put_document:{collection}:<uuid> key", async () => {
      await client.putDocument(T, "products", "sku-1", { sku: "sku-1", price: 3 });
      assert.deepEqual(await client.getDocument(T, "products", "sku-1"), { sku: "sku-1", price: 3 });
      const request = server.callsOf("PutDoc").at(-1)!.request as { request_id: string };
      assert.match(request.request_id, /^put_document:products:[0-9a-f-]{36}$/);
    });

    test("a node binding writes the node under the same request id", async () => {
      await client.putDocument(T, "products", "sku-2", { sku: "sku-2" }, {
        requestId: "rid-2",
        nodeBinding: { label: "product", graph: "catalog" },
      });
      assert.deepEqual(await client.getNode(T, "catalog", "product:sku-2"), { collection: "products", id: "sku-2" });
      const node = server.callsOf("PutNode").at(-1)!.request as { request_id: string };
      assert.equal(node.request_id, "rid-2");
    });

    test("getDocument of an unknown id is NOT_FOUND, with the server's reason", async () => {
      await assert.rejects(client.getDocument(T, "products", "missing"), (error: unknown) => {
        assert.ok(error instanceof RociaDbError);
        assert.equal(error.kind, "status");
        assert.ok(error.isNotFound());
        assert.equal(error.reason, "not_found");
        assert.equal(error.operation, "failed to load document");
        return true;
      });
    });

    test("deleteDocument is idempotent", async () => {
      await client.deleteDocument(T, "products", "sku-1", { requestId: "del-1" });
      await client.deleteDocument(T, "products", "sku-1");
      await assert.rejects(client.getDocument(T, "products", "sku-1"), (error: unknown) => (error as RociaDbError).isNotFound());
    });

    test("listDocuments paginates with ids paired to items and a total count", async () => {
      for (const id of ["a", "b", "c", "d", "e"]) await client.putDocument(T, "letters", id, { letter: id.toUpperCase() });
      const seen: string[] = [];
      let cursor: string | undefined;
      let pages = 0;
      do {
        const page = await client.listDocuments<{ letter: string }>(T, "letters", 2, cursor);
        assert.equal(page.totalCount, 5n);
        assert.equal(page.ids.length, page.items.length);
        page.ids.forEach((id, index) => assert.equal(page.items[index]!.letter, id.toUpperCase()));
        seen.push(...page.ids);
        cursor = page.nextCursor;
        pages += 1;
      } while (cursor);
      assert.deepEqual(seen, ["a", "b", "c", "d", "e"]);
      assert.equal(pages, 3);
      const sent = server.callsOf("ListDoc")[0]!.request as { page: { limit: number } };
      assert.equal(sent.page.limit, 2);
    });

    test("listings default to a page of 20, sent explicitly", async () => {
      await client.listDocuments(T, "letters");
      const sent = server.callsOf("ListDoc").at(-1)!.request as { page: { limit: number } };
      assert.equal(sent.page.limit, 20);
    });

    test("a server that sends no ids yields an empty ids array", async () => {
      server.sendIds = false;
      try {
        const page = await client.listDocuments(T, "letters", 2);
        assert.deepEqual(page.ids, []);
        assert.equal(page.items.length, 2);
      } finally {
        server.sendIds = true;
      }
    });

    test("searchDocuments and queryDocuments", async () => {
      await client.putDocument(T, "people", "p1", { name: "Ada", age: 36 });
      await client.putDocument(T, "people", "p2", { name: "Alan", age: 41 });
      await client.putDocument(T, "people", "p3", { name: "Grace", age: 36 });
      const found = await client.searchDocuments<{ name: string }>(T, "people", "age", 36);
      assert.deepEqual(found.ids, ["p1", "p3"]);
      assert.equal(found.totalCount, 2n);
      const queried = await client.queryDocuments<{ name: string }>(
        T,
        "people",
        [{ field: "age", operator: "in", values: [36, 41] }],
        [{ field: "age", direction: "desc" }],
        10,
      );
      assert.equal(queried.items[0]!.name, "Alan");
      assert.equal(queried.totalCount, 3n);
      const sent = server.callsOf("QueryDoc").at(-1)!.request as { filters: { operator: number }[]; sort: { direction: number }[] };
      assert.equal(sent.filters[0]!.operator, 2);
      assert.equal(sent.sort[0]!.direction, 2);
    });

    test("listCollections reports counts as bigints", async () => {
      const page = await client.listCollections(T);
      const letters = page.items.find((info) => info.collection === "letters");
      assert.equal(letters?.count, 5n);
    });

    test("a page limit of zero is rejected before any network call", async () => {
      const before = server.callsOf("ListDoc").length;
      await assert.rejects(client.listDocuments(T, "letters", 0), isKind("validation"));
      assert.equal(server.callsOf("ListDoc").length, before);
    });
  });

  describe("graph", () => {
    test("putNode / getNode / listNodes / listGraphs", async () => {
      await client.putNode(T, "g", "n:1", { name: "one" }, { requestId: "pn-1" });
      await client.putNode(T, "g", "n:2", { name: "two" });
      assert.deepEqual(await client.getNode(T, "g", "n:1"), { name: "one" });
      assert.deepEqual((await client.listNodes(T, "g")).items, ["n:1", "n:2"]);
      assert.ok((await client.listGraphs(T)).items.includes("g"));
      const generated = server.callsOf("PutNode").at(-1)!.request as { request_id: string };
      assert.match(generated.request_id, /^put_node:/);
    });

    test("addEdge / getEdge round-trip, with an add_edge:<uuid> key", async () => {
      await client.addEdge(T, "g", { edgeId: "e1", from: "n:1", to: "n:2", label: "knows", value: { weight: 1, a: 2 } });
      const edge = await client.getEdge<{ weight: number; a: number }>(T, "g", "e1");
      assert.deepEqual(edge, { edgeId: "e1", from: "n:1", to: "n:2", label: "knows", value: { a: 2, weight: 1 } });
      const request = server.callsOf("AddEdge").at(-1)!.request as { request_id: string };
      assert.match(request.request_id, /^add_edge:[0-9a-f-]{36}$/);
    });

    test("a second edge on a taken (from, label, to) triplet is ALREADY_EXISTS", async () => {
      await assert.rejects(
        client.addEdge(T, "g", { edgeId: "e2", from: "n:1", to: "n:2", label: "knows", value: {} }),
        (error: unknown) => (error as RociaDbError).isAlreadyExists(),
      );
    });

    test("getEdge of an unknown edge is NOT_FOUND, and deleteEdge is idempotent", async () => {
      await assert.rejects(client.getEdge(T, "g", "nope"), (error: unknown) => (error as RociaDbError).isNotFound());
      await client.deleteEdge(T, "g", "nope");
    });

    test("putNodes / addEdges batch writes, neighbors and neighbor nodes", async () => {
      await client.putNodes(T, "social", [
        { nodeId: "u:0", value: { n: 0 } },
        ...Array.from({ length: 25 }, (_, index) => ({ nodeId: `u:${index + 1}`, value: { n: index + 1 } })),
      ]);
      await client.addEdges(
        T,
        "social",
        Array.from({ length: 25 }, (_, index) => ({
          edgeId: `f${String(index + 1).padStart(2, "0")}`,
          from: "u:0",
          to: `u:${index + 1}`,
          label: "follows",
          value: {},
        })),
      );
      const first = await client.neighborsOut(T, "social", "u:0", "follows", 10);
      assert.equal(first.items.length, 10);
      assert.ok(first.nextCursor);
      const incoming = await client.neighborsIn(T, "social", "u:3", "follows");
      assert.deepEqual(incoming.items, [{ nodeId: "u:0", edgeId: "f03" }]);

      const hydrated = await client.neighborNodesOut<{ n: number }>(T, "social", "u:0", "follows", 5);
      assert.deepEqual(hydrated.items.map((item) => item.value.n), [1, 2, 3, 4, 5]);
      assert.equal(hydrated.items[0]!.edgeId, "f01");
      const next = await client.neighborNodesOut<{ n: number }>(T, "social", "u:0", "follows", 5, hydrated.nextCursor);
      assert.equal(next.items[0]!.value.n, 6);
      const back = await client.neighborNodesIn<{ n: number }>(T, "social", "u:7", "follows");
      assert.deepEqual(back.items.map((item) => item.value.n), [0]);

      const all = await client.getOutgoingNeighborNodes<{ n: number }>(T, "social", "u:0", "follows");
      assert.equal(all.length, 25);
      const allIn = await client.getIncomingNeighborNodes(T, "social", "u:25", "follows");
      assert.equal(allIn.length, 1);
    });

    test("putNodes keeps writes to the same node id in order", async () => {
      await client.putNodes(T, "order", [
        { nodeId: "x", value: { v: 1 } },
        { nodeId: "y", value: { v: 1 } },
        { nodeId: "x", value: { v: 2 } },
        { nodeId: "x", value: { v: 3 } },
      ]);
      assert.deepEqual(await client.getNode(T, "order", "x"), { v: 3 });
    });

    test("a batch encodes every payload before sending anything", async () => {
      const before = server.callsOf("PutNode").length;
      const cyclic: Record<string, unknown> = {};
      cyclic.self = cyclic;
      await assert.rejects(
        client.putNodes(T, "g", [{ nodeId: "ok", value: {} }, { nodeId: "bad", value: cyclic }]),
        isKind("encode"),
      );
      assert.equal(server.callsOf("PutNode").length, before);
    });
  });

  describe("files", () => {
    test("uploadFile chunks at 1 MiB, computes the checksum, and statFile reads it back", async () => {
      const bytes = patterned(2 * UPLOAD_CHUNK_BYTES + 10);
      await client.uploadFile(T, "assets", "blob.bin", bytes, { contentType: "application/x-test" });
      assert.deepEqual(server.uploadMessageSizes.at(-1), [UPLOAD_CHUNK_BYTES, UPLOAD_CHUNK_BYTES, 10]);
      const first = server.uploadFirstMessages.at(-1)!;
      assert.match(first.request_id, /^upload_file:/);
      const metadata = await client.statFile(T, "assets", "blob.bin");
      assert.equal(metadata.sizeBytes, BigInt(bytes.byteLength));
      assert.equal(metadata.contentType, "application/x-test");
      assert.deepEqual(Buffer.from(metadata.checksum), Buffer.from(sha256(bytes)));
      assert.ok(metadata.createdAt.toDate() instanceof Date);
      assert.deepEqual(Buffer.from(await client.downloadFile(T, "assets", "blob.bin")), bytes);
    });

    test("an empty file is one empty message", async () => {
      await client.uploadFile(T, "assets", "empty", new Uint8Array());
      assert.deepEqual(server.uploadMessageSizes.at(-1), [0]);
      assert.equal((await client.downloadFile(T, "assets", "empty")).byteLength, 0);
      assert.equal((await client.downloadFileVerified(T, "assets", "empty")).byteLength, 0);
    });

    test("timestamps travel on the first message and come back from statFile unchanged", async () => {
      await client.uploadFile(T, "assets", "dated", Buffer.from("x"), {
        timestamps: { createdAt: "2020-01-02T03:04:05Z", updatedAt: "2021-01-02T03:04:05.5+01:00" },
      });
      const metadata = await client.statFile(T, "assets", "dated");
      assert.equal(metadata.createdAt.asString(), "2020-01-02T03:04:05Z");
      assert.equal(metadata.updatedAt.toDate().toISOString(), "2021-01-02T02:04:05.500Z");
      // A FileMetadata's timestamps feed straight back in.
      await client.uploadFile(T, "assets", "copy", Buffer.from("x"), {
        timestamps: { createdAt: metadata.createdAt, updatedAt: metadata.updatedAt },
      });
      assert.equal((await client.statFile(T, "assets", "copy")).updatedAt.asString(), "2021-01-02T03:04:05.5+01:00");
    });

    test("uploadFileChunked re-chunks a stream of small pieces", async () => {
      const bytes = patterned(UPLOAD_CHUNK_BYTES + 12_345);
      await client.uploadFileChunked(T, "assets", "streamed", pieces(bytes, 64 * 1024), {
        sizeBytes: BigInt(bytes.byteLength),
        checksum: sha256(bytes),
        requestId: "up-1",
      });
      assert.deepEqual(server.uploadMessageSizes.at(-1), [UPLOAD_CHUNK_BYTES, 12_345]);
      assert.equal(server.uploadFirstMessages.at(-1)!.request_id, "up-1");
      assert.deepEqual(Buffer.from(await client.downloadFileVerified(T, "assets", "streamed")), bytes);
    });

    test("uploadFileChunked: an over-declared exact-multiple upload publishes nothing", async () => {
      const bytes = patterned(UPLOAD_CHUNK_BYTES + 5);
      const before = server.files.size;
      await assert.rejects(
        client.uploadFileChunked(T, "assets", "overshoot", pieces(bytes, 4096), {
          sizeBytes: BigInt(UPLOAD_CHUNK_BYTES),
          checksum: sha256(bytes),
        }),
        isKind("validation"),
      );
      assert.equal(server.files.size, before);
      assert.equal(server.files.has(`${T}\u0000assets\u0000overshoot`), false);
    });

    test("uploadFileChunked: a short source is a validation error and publishes nothing", async () => {
      await assert.rejects(
        client.uploadFileChunked(T, "assets", "short", pieces(Buffer.alloc(10), 3), { sizeBytes: 20n, checksum: sha256(Buffer.alloc(20)) }),
        isKind("validation"),
      );
      assert.equal(server.files.has(`${T}\u0000assets\u0000short`), false);
    });

    test("uploadFileChunked: a source that throws is kind io, ahead of the server's status", async () => {
      async function* failing(): AsyncGenerator<Uint8Array> {
        yield Buffer.alloc(100);
        throw new Error("disk on fire");
      }
      await assert.rejects(
        client.uploadFileChunked(T, "assets", "io", failing(), { sizeBytes: 1000n, checksum: sha256(Buffer.alloc(1000)) }),
        (error: unknown) => {
          assert.ok(error instanceof RociaDbError);
          assert.equal(error.kind, "io");
          assert.equal(error.context, "the upload chunk stream");
          assert.match(error.message, /disk on fire/);
          return true;
        },
      );
      assert.equal(server.files.has(`${T}\u0000assets\u0000io`), false);
    });

    test("uploadFileStream forwards caller-built messages unchanged", async () => {
      const bytes = Buffer.from("raw payload");
      await client.uploadFileStream([
        { tenantId: T, bucket: "assets", fileId: "raw", sizeBytes: BigInt(bytes.byteLength), checksum: sha256(bytes), chunk: bytes.subarray(0, 3), requestId: "raw-1" },
        { chunk: bytes.subarray(3) },
      ]);
      assert.deepEqual(server.uploadMessageSizes.at(-1), [3, bytes.byteLength - 3]);
      assert.equal(server.uploadFirstMessages.at(-1)!.content_type, "");
      assert.deepEqual(Buffer.from(await client.downloadFile(T, "assets", "raw")), bytes);
    });

    test("uploadFileStream validates nothing: the server's verdict comes back as a status", async () => {
      await assert.rejects(
        client.uploadFileStream([{ tenantId: T, bucket: "assets", fileId: "bad", sizeBytes: 1n, checksum: new Uint8Array(3), chunk: Buffer.from("x") }]),
        (error: unknown) => (error as RociaDbError).isInvalidArgument(),
      );
    });

    test("a file over maxFileBytes is rejected locally", async () => {
      const small = await new RociaDbBuilder().host(server.address).disableAuth().maxFileBytes(4).build();
      try {
        const before = server.callsOf("Upload").length;
        await assert.rejects(small.uploadFile(T, "assets", "big", Buffer.alloc(5)), (error: unknown) => {
          assert.ok(error instanceof RociaDbError);
          assert.equal(error.kind, "validation");
          assert.match(error.message, /4-byte maxFileBytes/);
          return true;
        });
        await assert.rejects(
          small.uploadFileChunked(T, "assets", "big", [], { sizeBytes: 5n, checksum: new Uint8Array(32) }),
          isKind("validation"),
        );
        assert.equal(server.callsOf("Upload").length, before);
        await small.uploadFile(T, "assets", "fits", Buffer.alloc(4));
      } finally {
        small.close();
      }
    });

    test("a supplied checksum of the wrong length is a validation error", async () => {
      await assert.rejects(client.uploadFile(T, "assets", "x", Buffer.from("x"), { checksum: new Uint8Array(31) }), isKind("validation"));
    });

    test("downloadFileStream yields chunks; breaking out cancels the call", async () => {
      server.downloadChunkBytes = 1000;
      try {
        const bytes = patterned(10_000);
        await client.uploadFile(T, "assets", "chunks", bytes);
        const sizes: number[] = [];
        for await (const chunk of await client.downloadFileStream(T, "assets", "chunks")) {
          sizes.push(chunk.byteLength);
          if (sizes.length === 3) break;
        }
        assert.deepEqual(sizes, [1000, 1000, 1000]);
      } finally {
        server.downloadChunkBytes = 64 * 1024;
      }
    });

    test("downloadFileStream of a missing file fails when it is opened", async () => {
      await assert.rejects(client.downloadFileStream(T, "assets", "missing"), (error: unknown) => (error as RociaDbError).isNotFound());
    });

    test("downloadFileVerified detects corruption and truncation", async () => {
      const bytes = patterned(5000);
      await client.uploadFile(T, "assets", "fragile", bytes);
      server.corruptDownload = (data) => {
        const copy = Buffer.from(data);
        copy[10] = copy[10]! ^ 0xff;
        return copy;
      };
      try {
        await assert.rejects(client.downloadFileVerified(T, "assets", "fragile"), (error: unknown) => {
          assert.ok(error instanceof RociaDbError);
          assert.equal(error.kind, "checksumMismatch");
          assert.deepEqual(Buffer.from(error.expectedChecksum!), Buffer.from(sha256(bytes)));
          return true;
        });
        server.corruptDownload = (data) => data.subarray(0, 4000);
        await assert.rejects(client.downloadFileVerified(T, "assets", "fragile"), (error: unknown) => {
          assert.ok(error instanceof RociaDbError);
          assert.equal(error.kind, "sizeMismatch");
          assert.equal(error.expectedSize, 5000n);
          assert.equal(error.actualSize, 4000n);
          return true;
        });
        server.corruptDownload = (data) => Buffer.concat([data, Buffer.alloc(1)]);
        await assert.rejects(client.downloadFileVerified(T, "assets", "fragile"), isKind("sizeMismatch"));
      } finally {
        server.corruptDownload = undefined;
      }
    });

    test("downloadFileVerifiedTo writes into a Node Writable and a WHATWG WritableStream", async () => {
      const bytes = patterned(300_000);
      await client.uploadFile(T, "assets", "to", bytes);
      const passThrough = new PassThrough();
      const received: Buffer[] = [];
      passThrough.on("data", (chunk: Buffer) => received.push(chunk));
      assert.equal(await client.downloadFileVerifiedTo(T, "assets", "to", passThrough), 300_000n);
      assert.deepEqual(Buffer.concat(received), bytes);

      const whatwg: Uint8Array[] = [];
      const stream = new WritableStream<Uint8Array>({ write: (chunk) => void whatwg.push(chunk) });
      assert.equal(await client.downloadFileVerifiedTo(T, "assets", "to", stream), 300_000n);
      assert.deepEqual(Buffer.concat(whatwg), bytes);
    });

    test("downloadFileVerifiedTo: a writer that refuses bytes is kind io", async () => {
      await client.uploadFile(T, "assets", "refused", patterned(1000));
      const refusing = new Writable({
        write(_chunk, _encoding, callback) {
          callback(new Error("disk full"));
        },
      });
      await assert.rejects(client.downloadFileVerifiedTo(T, "assets", "refused", refusing), (error: unknown) => {
        assert.ok(error instanceof RociaDbError);
        assert.equal(error.kind, "io");
        assert.equal(error.context, "writing the downloaded file");
        return true;
      });
    });

    test("listBuckets / listFiles / deleteFile (idempotent)", async () => {
      assert.ok((await client.listBuckets(T)).items.includes("assets"));
      const files = await client.listFiles(T, "assets", 200);
      assert.ok(files.items.includes("blob.bin"));
      await client.deleteFile(T, "assets", "blob.bin", { requestId: "df-1" });
      await client.deleteFile(T, "assets", "blob.bin");
      await assert.rejects(client.statFile(T, "assets", "blob.bin"), (error: unknown) => (error as RociaDbError).isNotFound());
      const request = server.callsOf("Delete").at(-1)!.request as { request_id: string };
      assert.match(request.request_id, /^delete_file:/);
    });
  });

  test("listTenants", async () => {
    assert.ok((await client.listTenants()).items.includes(T));
  });

  test("retry replays ABORTED with the same idempotency key, and stops at maxAttempts", async () => {
    server.failNext("PutNode", grpc.status.ABORTED, 2);
    const before = server.callsOf("PutNode").length;
    await client.retry({ maxAttempts: 5, baseDelayMs: 1 }, () => client.putNode(T, "g", "retried", {}, { requestId: "same" }));
    const attempts = server.callsOf("PutNode").slice(before);
    assert.equal(attempts.length, 3);
    assert.ok(attempts.every((call) => (call.request as { request_id: string }).request_id === "same"));

    server.failNext("GetNode", grpc.status.ABORTED, 10);
    const getBefore = server.callsOf("GetNode").length;
    await assert.rejects(client.retry({ maxAttempts: 2, baseDelayMs: 1 }, () => client.getNode(T, "g", "retried")), (error: unknown) =>
      (error as RociaDbError).isAborted(),
    );
    assert.equal(server.callsOf("GetNode").length - getBefore, 2);
    server.clearFailures("GetNode");
  });

  test("retry leaves UNAVAILABLE alone unless retryUnavailable is set", async () => {
    server.failNext("GetNode", grpc.status.UNAVAILABLE, 1);
    await assert.rejects(client.retry({ baseDelayMs: 1 }, () => client.getNode(T, "g", "retried")), (error: unknown) =>
      (error as RociaDbError).code === grpc.status.UNAVAILABLE,
    );
    server.failNext("GetNode", grpc.status.UNAVAILABLE, 1);
    await client.retry({ baseDelayMs: 1, retryUnavailable: true }, () => client.getNode(T, "g", "retried"));
  });

  test("requestTimeout fails a slow unary call with DEADLINE_EXCEEDED", async () => {
    const timed = await new RociaDbBuilder().host(server.address).disableAuth().requestTimeout(50).build();
    server.delay("ListTenants", 300);
    try {
      await assert.rejects(timed.listTenants(), (error: unknown) => {
        assert.ok(error instanceof RociaDbError);
        assert.equal(error.code, grpc.status.DEADLINE_EXCEEDED);
        return true;
      });
    } finally {
      server.delay("ListTenants", 0);
      timed.close();
    }
  });

  test("buildWithChannel uses the caller's channel and leaves it open on close", async () => {
    const channel = new grpc.Channel(server.address.replace("http://", ""), grpc.credentials.createInsecure(), {});
    const onChannel = await new RociaDbBuilder().disableAuth().buildWithChannel(channel);
    assert.ok((await onChannel.listTenants()).items.includes(T));
    onChannel.close();
    assert.notEqual(channel.getConnectivityState(false), grpc.connectivityState.SHUTDOWN);
    await assert.rejects(
      new RociaDbBuilder().disableAuth().maxDecodingMessageSize(16 * 1024 * 1024).buildWithChannel(channel),
      (error: unknown) => {
        assert.ok(error instanceof RociaDbError);
        assert.equal(error.kind, "config");
        assert.match(error.message, /grpc\.max_receive_message_length/);
        return true;
      },
    );
    channel.close();
  });
});

describe("with auth", () => {
  const server = new FakeRociaDb();
  const idp = new MockIdp();

  before(async () => {
    await server.start();
    await idp.start();
    idp.onToken = (token) => server.acceptedTokens.add(token);
  });
  after(async () => {
    await server.stop();
    await idp.stop();
  });
  beforeEach(() => {
    idp.failures = 0;
    idp.expiresIn = 600;
  });

  async function build(): Promise<RociaDbClient> {
    return new RociaDbBuilder().host(server.address).authClientCredentials(idp.url, "client", "secret").build();
  }

  test("build fetches a token and every call carries it", async () => {
    const client = await build();
    try {
      assert.equal(idp.lastForm?.get("grant_type"), "client_credentials");
      assert.equal(idp.lastForm?.get("client_id"), "client");
      await client.listTenants();
      assert.equal(server.calls.at(-1)!.authorization, `Bearer token-${idp.requests}`);
    } finally {
      client.close();
    }
  });

  test("a unary call answered UNAUTHENTICATED refreshes the token and retries once", async () => {
    const client = await build();
    try {
      const tokensBefore = idp.requests;
      server.failNext("ListTenants", grpc.status.UNAUTHENTICATED, 1);
      await client.listTenants();
      assert.equal(idp.requests, tokensBefore + 1);
      const calls = server.callsOf("ListTenants").slice(-2);
      assert.notEqual(calls[0]!.authorization, calls[1]!.authorization);
    } finally {
      client.close();
    }
  });

  test("a second UNAUTHENTICATED is returned, never looped on", async () => {
    const client = await build();
    try {
      const before = server.callsOf("ListGraphs").length;
      server.failNext("ListGraphs", grpc.status.UNAUTHENTICATED, 5);
      await assert.rejects(client.listGraphs(T), (error: unknown) => (error as RociaDbError).isUnauthenticated());
      assert.equal(server.callsOf("ListGraphs").length - before, 2);
      server.clearFailures("ListGraphs");
    } finally {
      client.close();
    }
  });

  test("a failed refresh returns the original UNAUTHENTICATED", async () => {
    const client = await build();
    try {
      idp.failures = 1;
      server.failNext("ListBuckets", grpc.status.UNAUTHENTICATED, 1);
      await assert.rejects(client.listBuckets(T), (error: unknown) => (error as RociaDbError).isUnauthenticated());
    } finally {
      client.close();
    }
  });

  test("PERMISSION_DENIED is not retried", async () => {
    const client = await build();
    try {
      const tokensBefore = idp.requests;
      server.failNext("ListFiles", grpc.status.PERMISSION_DENIED, 1);
      await assert.rejects(client.listFiles(T, "b"), (error: unknown) => (error as RociaDbError).isPermissionDenied());
      assert.equal(idp.requests, tokensBefore);
    } finally {
      client.close();
    }
  });

  test("uploadFile replays once on UNAUTHENTICATED under the same request id", async () => {
    const client = await build();
    try {
      server.failNext("Upload", grpc.status.UNAUTHENTICATED, 1);
      const before = server.callsOf("Upload").length;
      await client.uploadFile(T, "b", "replayed", Buffer.from("hello"), { requestId: "same-upload" });
      assert.equal(server.callsOf("Upload").length - before, 2);
      assert.equal(server.uploadFirstMessages.at(-1)!.request_id, "same-upload");
    } finally {
      client.close();
    }
  });

  test("the call opening a download replays once on UNAUTHENTICATED", async () => {
    const client = await build();
    try {
      await client.uploadFile(T, "b", "dl", Buffer.from("payload"));
      server.failNext("Download", grpc.status.UNAUTHENTICATED, 1);
      assert.equal(Buffer.from(await client.downloadFile(T, "b", "dl")).toString(), "payload");
    } finally {
      client.close();
    }
  });

  test("a streaming call refreshes first when the token is nearly expired", async () => {
    idp.expiresIn = 3; // under the five-second streaming margin
    const client = await build();
    try {
      const before = idp.requests;
      await client.uploadFile(T, "b", "fresh", Buffer.from("x"));
      assert.equal(idp.requests, before + 1);
    } finally {
      client.close();
    }
  });

  test("refreshAuthToken fetches now; concurrent refreshes coalesce", async () => {
    const client = await build();
    try {
      const before = idp.requests;
      idp.delayMs = 50;
      await Promise.all([client.refreshAuthToken(), client.refreshAuthToken(), client.refreshAuthToken()]);
      assert.equal(idp.requests, before + 1);
    } finally {
      idp.delayMs = 0;
      client.close();
    }
  });

  test("invalidateAuthToken wakes the background refresh without waiting", async () => {
    const client = await build();
    try {
      const before = idp.requests;
      client.invalidateAuthToken();
      for (let index = 0; index < 100 && idp.requests === before; index += 1) {
        await new Promise((resolve) => setTimeout(resolve, 10));
      }
      assert.equal(idp.requests, before + 1);
    } finally {
      client.close();
    }
  });

  test("an IdP failure at build is kind auth, and the token URL is never in the message", async () => {
    idp.failures = 1;
    await assert.rejects(build(), (error: unknown) => {
      assert.ok(error instanceof RociaDbError);
      assert.equal(error.kind, "auth");
      assert.doesNotMatch(error.message, /127\.0\.0\.1/);
      return true;
    });
  });

  test("util.inspect shows the host and auth state, never a credential", async () => {
    const client = await build();
    try {
      const { inspect } = await import("node:util");
      const rendered = inspect(client);
      assert.match(rendered, /authEnabled: true/);
      assert.doesNotMatch(rendered, /secret|token-/);
    } finally {
      client.close();
    }
  });
});

describe("build failures", () => {
  test("a missing AUTH_* variable is kind config", async () => {
    const saved = { ...process.env };
    delete process.env.AUTH_TOKEN_URL;
    delete process.env.AUTH_CLIENT_ID;
    delete process.env.AUTH_CLIENT_SECRET;
    try {
      await assert.rejects(new RociaDbBuilder().build(), (error: unknown) => {
        assert.ok(error instanceof RociaDbError);
        assert.equal(error.kind, "config");
        assert.match(error.message, /AUTH_TOKEN_URL/);
        return true;
      });
    } finally {
      Object.assign(process.env, saved);
    }
  });

  test("zero timeouts and a zero maxFileBytes are kind config", async () => {
    const base = (): RociaDbBuilder => new RociaDbBuilder().disableAuth();
    await assert.rejects(base().connectTimeout(0).build(), isKind("config"));
    await assert.rejects(base().requestTimeout(0).build(), isKind("config"));
    await assert.rejects(base().maxFileBytes(0).build(), isKind("config"));
  });

  test("a host with a path is kind config", async () => {
    await assert.rejects(new RociaDbBuilder().host("http://127.0.0.1:1/v1").disableAuth().build(), isKind("config"));
  });

  test("an unreachable host is kind connection", async () => {
    await assert.rejects(new RociaDbBuilder().host("http://127.0.0.1:1").disableAuth().connectTimeout(200).build(), isKind("connection"));
  });
});
