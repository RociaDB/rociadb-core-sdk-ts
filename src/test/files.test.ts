import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { PassThrough } from "node:stream";
import test from "node:test";
import { RociaDbError } from "../errors.js";
import {
  chunkSinkFor,
  chunkUploadRequests,
  DEFAULT_MAX_FILE_BYTES,
  rechunkUploadRequests,
  requireChecksum,
  resolveChecksum,
  toWireUploadRequest,
  UPLOAD_CHUNK_BYTES,
  uploadMetadata,
  validateFileSize,
  VerifiedDownload,
  type UploadMetadata,
} from "../files.js";
import type * as wire from "../proto.js";
import { FileTimestamp } from "../timestamp.js";

const MIB = UPLOAD_CHUNK_BYTES;
const METADATA: UploadMetadata = uploadMetadata("t", "b", "f", Buffer.alloc(32, 7), "rid", undefined, undefined);

async function* source(total: number, readSize: number): AsyncGenerator<Uint8Array> {
  let remaining = total;
  let fill = 0;
  while (remaining > 0) {
    const size = Math.min(readSize, remaining);
    yield new Uint8Array(size).fill(fill++ % 256);
    remaining -= size;
  }
}

async function collect(iterable: AsyncIterable<wire.UploadRequest>): Promise<wire.UploadRequest[]> {
  const messages: wire.UploadRequest[] = [];
  for await (const message of iterable) messages.push(message);
  return messages;
}

async function sizes(total: number, readSize: number, declared = total): Promise<number[]> {
  return (await collect(rechunkUploadRequests(METADATA, BigInt(declared), source(total, readSize)))).map(
    (message) => message.chunk.byteLength,
  );
}

function rejectsKind(kind: RociaDbError["kind"], pattern?: RegExp) {
  return (error: unknown): boolean => {
    assert.ok(error instanceof RociaDbError, String(error));
    assert.equal(error.kind, kind, error.message);
    if (pattern) assert.match(error.message, pattern);
    return true;
  };
}

test("constants match the wire contract", () => {
  assert.equal(UPLOAD_CHUNK_BYTES, 1_048_576);
  assert.equal(DEFAULT_MAX_FILE_BYTES, 5n * 1024n ** 3n);
});

test("rechunk: re-assembles small pieces into exact 1 MiB messages plus a remainder", async () => {
  assert.deepEqual(await sizes(0, 65_536), [0]);
  assert.deepEqual(await sizes(1, 65_536), [1]);
  assert.deepEqual(await sizes(MIB, 65_536), [MIB]);
  assert.deepEqual(await sizes(MIB + 1, 65_536), [MIB, 1]);
  assert.deepEqual(await sizes(3 * MIB, 512 * 1024), [MIB, MIB, MIB]);
  assert.deepEqual(await sizes(2_500_000, 4_096), [MIB, MIB, 2_500_000 - 2 * MIB]);
});

test("rechunk: an oversized source piece is sliced without growing the buffer", async () => {
  assert.deepEqual(await sizes(3 * MIB + 5, 3 * MIB + 5), [MIB, MIB, MIB, 5]);
});

test("rechunk: metadata only on the first message, and the bytes arrive intact", async () => {
  const bytes = Buffer.alloc(MIB + 100);
  for (let index = 0; index < bytes.byteLength; index += 1) bytes[index] = index % 253;
  async function* pieces(): AsyncGenerator<Uint8Array> {
    for (let offset = 0; offset < bytes.byteLength; offset += 70_001) yield bytes.subarray(offset, offset + 70_001);
  }
  const metadata = uploadMetadata("t", "b", "f", Buffer.alloc(32, 1), "rid", "text/plain", {
    createdAt: "2020-01-01T00:00:00Z",
    updatedAt: new FileTimestamp("2021-01-01T00:00:00Z"),
  });
  const messages = await collect(rechunkUploadRequests(metadata, BigInt(bytes.byteLength), pieces()));
  assert.equal(messages.length, 2);
  const [first, second] = messages as [wire.UploadRequest, wire.UploadRequest];
  assert.equal(first.tenant_id, "t");
  assert.equal(first.size_bytes, String(bytes.byteLength));
  assert.equal(first.content_type, "text/plain");
  assert.equal(first.request_id, "rid");
  assert.equal(first.created_at, "2020-01-01T00:00:00Z");
  assert.equal(first.updated_at, "2021-01-01T00:00:00Z");
  assert.equal(second.tenant_id, "");
  assert.equal(second.request_id, "");
  assert.equal(second.checksum.byteLength, 0);
  assert.deepEqual(Buffer.concat(messages.map((message) => message.chunk)), bytes);
});

test("rechunk: an overshoot fails before yielding the data that exceeds sizeBytes", async () => {
  await assert.rejects(sizes(2_000, 500, 1_000), rejectsKind("validation", /received more data than sizeBytes \(1000 bytes\)/));
});

test("rechunk: an over-declared exact 1 MiB multiple never emits the completing chunk", async () => {
  const emitted: number[] = [];
  await assert.rejects(async () => {
    for await (const message of rechunkUploadRequests(METADATA, BigInt(2 * MIB), source(2 * MIB + 1, 65_536))) {
      emitted.push(message.chunk.byteLength);
    }
  }, rejectsKind("validation"));
  // The first chunk may go; the one completing the declared total must not.
  assert.deepEqual(emitted, [MIB]);
});

test("rechunk: a short source fails once it ends", async () => {
  await assert.rejects(sizes(500, 500, 1_000), rejectsKind("validation", /sent 500 bytes but sizeBytes declared 1000/));
});

test("rechunk: a source that throws early is kind io, and is not read further", async () => {
  let reads = 0;
  async function* failing(): AsyncGenerator<Uint8Array> {
    reads += 1;
    yield new Uint8Array(10);
    reads += 1;
    throw new Error("EIO");
  }
  await assert.rejects(
    collect(rechunkUploadRequests(METADATA, 100n, failing())),
    (error: unknown) => {
      assert.ok(error instanceof RociaDbError);
      assert.equal(error.kind, "io");
      assert.equal(error.context, "the upload chunk stream");
      assert.equal((error.cause as Error).message, "EIO");
      return true;
    },
  );
  assert.equal(reads, 2);
});

test("rechunk: a source that throws after every declared byte was read is forgiven", async () => {
  const warnings: unknown[] = [];
  const original = console.warn;
  console.warn = (message: unknown) => void warnings.push(message);
  try {
    for (const size of [10, MIB, MIB + 10]) {
      async function* failingAfterAll(): AsyncGenerator<Uint8Array> {
        yield new Uint8Array(size);
        throw new Error("EIO after the end");
      }
      const messages = await collect(rechunkUploadRequests(METADATA, BigInt(size), failingAfterAll()));
      assert.equal(messages.reduce((sum, message) => sum + message.chunk.byteLength, 0), size);
    }
  } finally {
    console.warn = original;
  }
  assert.equal(warnings.length, 3);
});

test("rechunk: a zero-byte declaration is never forgiven a failing source", async () => {
  async function* failingAtOnce(): AsyncGenerator<Uint8Array> {
    throw new Error("EIO");
  }
  await assert.rejects(collect(rechunkUploadRequests(METADATA, 0n, failingAtOnce())), rejectsKind("io"));
});

test("rechunk: a non-Uint8Array piece is kind io; abandoning the stream closes the source", async () => {
  await assert.rejects(
    collect(rechunkUploadRequests(METADATA, 3n, ["abc" as unknown as Uint8Array])),
    rejectsKind("io"),
  );
  let closed = false;
  async function* endless(): AsyncGenerator<Uint8Array> {
    try {
      for (;;) yield new Uint8Array(MIB);
    } finally {
      closed = true;
    }
  }
  const iterator = rechunkUploadRequests(METADATA, BigInt(10 * MIB), endless());
  await iterator.next();
  await iterator.return(undefined);
  assert.equal(closed, true);
});

test("chunkUploadRequests: 1 MiB chunks, one empty message for an empty file", () => {
  assert.deepEqual([...chunkUploadRequests(METADATA, new Uint8Array())].map((m) => m.chunk.byteLength), [0]);
  const messages = [...chunkUploadRequests(METADATA, new Uint8Array(2 * MIB + 3))];
  assert.deepEqual(messages.map((m) => m.chunk.byteLength), [MIB, MIB, 3]);
  assert.equal(messages[0]!.size_bytes, String(2 * MIB + 3));
  assert.equal(messages[0]!.content_type, "application/octet-stream");
  assert.equal(messages[1]!.file_id, "");
});

test("toWireUploadRequest forwards every field as given, defaults for the rest", () => {
  assert.deepEqual(toWireUploadRequest({ chunk: Buffer.from("x") }), {
    tenant_id: "",
    bucket: "",
    file_id: "",
    size_bytes: "0",
    content_type: "",
    checksum: Buffer.alloc(0),
    chunk: Buffer.from("x"),
    request_id: "",
    created_at: "",
    updated_at: "",
  });
  const full = toWireUploadRequest({
    tenantId: "t",
    bucket: "b",
    fileId: "f",
    sizeBytes: 9_007_199_254_740_993n,
    contentType: "c",
    checksum: new Uint8Array(3),
    chunk: new Uint8Array(2),
    requestId: "r",
    createdAt: "a",
    updatedAt: "u",
  });
  assert.equal(full.size_bytes, "9007199254740993");
  assert.equal(full.checksum.byteLength, 3);
  assert.equal(full.created_at, "a");
});

test("validateFileSize and requireChecksum", async () => {
  validateFileSize(10n, 10n);
  assert.throws(() => validateFileSize(11n, 10n), rejectsKind("validation", /exceeds the client's 10-byte maxFileBytes limit/));
  assert.throws(() => validateFileSize(-1n, 10n), rejectsKind("validation"));
  assert.equal(requireChecksum(new Uint8Array(32)).byteLength, 32);
  assert.throws(() => requireChecksum(new Uint8Array(31)), rejectsKind("validation", /exactly 32 bytes/));
  const bytes = new Uint8Array(3 * MIB + 1).fill(5);
  assert.deepEqual(await resolveChecksum(bytes), createHash("sha256").update(bytes).digest());
  assert.deepEqual(await resolveChecksum(bytes, new Uint8Array(32).fill(1)), Buffer.alloc(32, 1));
});

test("VerifiedDownload: size first, then the digest; an overshoot fails at once", () => {
  const bytes = Buffer.from("hello world");
  const digest = createHash("sha256").update(bytes).digest();
  const ok = new VerifiedDownload(11n);
  ok.record(bytes.subarray(0, 5));
  ok.record(bytes.subarray(5));
  assert.equal(ok.finish(digest), 11n);

  const over = new VerifiedDownload(4n);
  assert.throws(() => over.record(bytes), (error: unknown) => {
    assert.ok(error instanceof RociaDbError);
    assert.equal(error.kind, "sizeMismatch");
    assert.equal(error.expectedSize, 4n);
    assert.equal(error.actualSize, 11n);
    return true;
  });

  const short = new VerifiedDownload(12n);
  short.record(bytes);
  assert.throws(() => short.finish(digest), rejectsKind("sizeMismatch"));

  const corrupt = new VerifiedDownload(11n);
  corrupt.record(Buffer.from("hello World"));
  assert.throws(() => corrupt.finish(digest), (error: unknown) => {
    assert.ok(error instanceof RociaDbError);
    assert.equal(error.kind, "checksumMismatch");
    assert.match(error.message, new RegExp(digest.toString("hex")));
    assert.deepEqual(Buffer.from(error.expectedChecksum!), digest);
    return true;
  });
});

test("chunkSinkFor: a Node writable that errors after the fact is reported as kind io", async () => {
  const stream = new PassThrough();
  const sink = chunkSinkFor(stream);
  stream.on("data", () => undefined);
  await sink.write(Buffer.from("a"));
  stream.destroy(new Error("broken pipe"));
  await new Promise((resolve) => setImmediate(resolve));
  await assert.rejects(sink.write(Buffer.from("b")), rejectsKind("io", /writing the downloaded file failed/));
  sink.release();
});
