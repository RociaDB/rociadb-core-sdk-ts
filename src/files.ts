/**
 * The file-transfer helpers behind {@link RociaDbClient}'s upload and download methods.
 * Pure, network-free functions, exported so their wire shapes and edge cases can be
 * unit-tested without a server.
 */
import { createHash, type Hash } from "node:crypto";
import { hex, ioError, RociaDbError, validationError } from "./errors.js";
import { warn } from "./log.js";
import type * as wire from "./proto.js";
import { timestampString } from "./timestamp.js";
import type { DownloadWriter, FileTimestamps, UploadRequest } from "./types.js";

/**
 * Size of every upload message the SDK emits, except the last. This is the server's
 * per-message ceiling, so it is the fewest messages a file can take, and the only chunk
 * size safe against a server older than `1.0.0-rc.16`, which reassembled downloads from a
 * guessed chunk count.
 */
export const UPLOAD_CHUNK_BYTES = 1_048_576;
/** Default of {@link RociaDbBuilder.maxFileBytes}: the server's default `limits.max_file_bytes`. */
export const DEFAULT_MAX_FILE_BYTES = 5n * 1024n * 1024n * 1024n;
/** SHA-256 digest length the server requires. */
export const CHECKSUM_BYTES = 32;
export const DEFAULT_CONTENT_TYPE = "application/octet-stream";
/** `RociaDbError.context` of a failed upload chunk source. */
export const UPLOAD_SOURCE_CONTEXT = "the upload chunk stream";
/** `RociaDbError.context` of a download writer that refused bytes. */
export const DOWNLOAD_WRITE_CONTEXT = "writing the downloaded file";
const BIG_CHUNK = BigInt(UPLOAD_CHUNK_BYTES);

/** The metadata the first message of an upload carries. */
export interface UploadMetadata {
  tenantId: string;
  bucket: string;
  fileId: string;
  contentType: string;
  checksum: Buffer;
  requestId: string;
  createdAt: string;
  updatedAt: string;
}

export function uploadMetadata(
  tenantId: string,
  bucket: string,
  fileId: string,
  checksum: Buffer,
  requestId: string,
  contentType: string | undefined,
  timestamps: FileTimestamps | undefined,
): UploadMetadata {
  return {
    tenantId,
    bucket,
    fileId,
    contentType: contentType ?? DEFAULT_CONTENT_TYPE,
    checksum,
    requestId,
    createdAt: timestamps ? timestampString(timestamps.createdAt) : "",
    updatedAt: timestamps ? timestampString(timestamps.updatedAt) : "",
  };
}

/** Reject a file larger than the client's `maxFileBytes` ceiling (or a negative size). */
export function validateFileSize(sizeBytes: bigint, maxFileBytes: bigint): void {
  if (sizeBytes < 0n) throw validationError("file size must not be negative");
  if (sizeBytes > maxFileBytes) {
    throw validationError(
      `file is ${sizeBytes} bytes, which exceeds the client's ${maxFileBytes}-byte maxFileBytes limit`,
    );
  }
}

/** Require a checksum of exactly {@link CHECKSUM_BYTES} bytes. */
export function requireChecksum(checksum: Uint8Array): Buffer {
  if (!(checksum instanceof Uint8Array) || checksum.byteLength !== CHECKSUM_BYTES) {
    throw validationError(
      `file checksum must be exactly ${CHECKSUM_BYTES} bytes (a SHA-256 digest), got ${
        checksum instanceof Uint8Array ? checksum.byteLength : typeof checksum
      }`,
    );
  }
  return Buffer.from(checksum);
}

/**
 * The supplied checksum (length-checked), or the SHA-256 of `bytes`. A buffer over 1 MiB
 * is hashed one megabyte at a time with a yield to the event loop in between, so hashing
 * a multi-gigabyte buffer does not starve every other task.
 */
export async function resolveChecksum(bytes: Uint8Array, checksum?: Uint8Array): Promise<Buffer> {
  if (checksum !== undefined) return requireChecksum(checksum);
  const hash = createHash("sha256");
  for (let offset = 0; offset < bytes.byteLength; offset += UPLOAD_CHUNK_BYTES) {
    if (offset > 0) await new Promise((resolve) => setImmediate(resolve));
    hash.update(bytes.subarray(offset, offset + UPLOAD_CHUNK_BYTES));
  }
  return hash.digest();
}

function firstRequest(metadata: UploadMetadata, sizeBytes: bigint, chunk: Buffer): wire.UploadRequest {
  return {
    tenant_id: metadata.tenantId,
    bucket: metadata.bucket,
    file_id: metadata.fileId,
    size_bytes: sizeBytes.toString(),
    content_type: metadata.contentType,
    checksum: metadata.checksum,
    chunk,
    request_id: metadata.requestId,
    created_at: metadata.createdAt,
    updated_at: metadata.updatedAt,
  };
}

function laterRequest(chunk: Buffer): wire.UploadRequest {
  return {
    tenant_id: "",
    bucket: "",
    file_id: "",
    size_bytes: "0",
    content_type: "",
    checksum: Buffer.alloc(0),
    chunk,
    request_id: "",
    created_at: "",
    updated_at: "",
  };
}

/**
 * The message sequence of an in-memory upload: 1 MiB chunks, metadata on the first
 * message only, and one empty message for a zero-byte file (the metadata has to travel
 * on something). Rebuildable, so `uploadFile` can replay it without copying the buffer.
 */
export function* chunkUploadRequests(metadata: UploadMetadata, bytes: Uint8Array): Generator<wire.UploadRequest> {
  const buffer = Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const sizeBytes = BigInt(buffer.byteLength);
  if (buffer.byteLength === 0) {
    yield firstRequest(metadata, sizeBytes, buffer);
    return;
  }
  for (let offset = 0; offset < buffer.byteLength; offset += UPLOAD_CHUNK_BYTES) {
    const chunk = buffer.subarray(offset, offset + UPLOAD_CHUNK_BYTES);
    yield offset === 0 ? firstRequest(metadata, sizeBytes, chunk) : laterRequest(chunk);
  }
}

type Source = AsyncIterable<Uint8Array> | Iterable<Uint8Array>;

function iteratorOf(source: Source): AsyncIterator<Uint8Array> | Iterator<Uint8Array> {
  const asyncFactory = (source as AsyncIterable<Uint8Array>)[Symbol.asyncIterator];
  if (typeof asyncFactory === "function") return asyncFactory.call(source);
  return (source as Iterable<Uint8Array>)[Symbol.iterator]();
}

/**
 * Re-chunk a source of arbitrarily-sized pieces into the upload message sequence of
 * {@link RociaDbClient.uploadFileChunked}: exactly 1 MiB per message except the last,
 * metadata on the first message only, and never more than one outgoing chunk buffered.
 *
 * It agrees with the server about what happened, which is the point of the rules below:
 *
 * - **An overshoot never publishes.** The declared total is checked against every byte in
 *   hand — sent, buffered or pending — before anything is emitted, and the chunk that
 *   *completes* `sizeBytes` is held back until the source confirms it has nothing more.
 *   A source with more bytes than declared therefore fails with `kind: "validation"`
 *   before the server ever receives a complete stream.
 * - **A short source** fails with `kind: "validation"` once it ends.
 * - **A source that throws** fails with `kind: "io"` (context `"the upload chunk stream"`)
 *   and is not read further — unless every declared byte had already been read, in which
 *   case the upload completes (with a warning) and the server's verdict stands. The one
 *   exception is a zero-byte declaration, which is never forgiven: forgiving it would
 *   publish an empty file over whatever that `fileId` held.
 *
 * Errors are thrown from the generator; the caller cancels the call, so nothing is
 * published.
 */
export async function* rechunkUploadRequests(
  metadata: UploadMetadata,
  sizeBytes: bigint,
  chunks: Source,
): AsyncGenerator<wire.UploadRequest> {
  const iterator = iteratorOf(chunks);
  const buffer = Buffer.allocUnsafe(UPLOAD_CHUNK_BYTES);
  let buffered = 0;
  let pending: Buffer = Buffer.alloc(0);
  let pendingOffset = 0;
  let totalWritten = 0n;
  let wroteAny = false;
  let sourceExhausted = false;
  let first = true;

  const unsent = (): bigint => BigInt(buffered + (pending.byteLength - pendingOffset));
  const emit = (length: number): wire.UploadRequest => {
    // Copied out: `buffer` is reused for the next chunk while grpc-js may still hold this one.
    const chunk = Buffer.from(buffer.subarray(0, length));
    buffer.copy(buffer, 0, length, buffered);
    buffered -= length;
    totalWritten += BigInt(length);
    wroteAny = true;
    const request = first ? firstRequest(metadata, sizeBytes, chunk) : laterRequest(chunk);
    first = false;
    return request;
  };
  const drainPending = (): void => {
    const take = Math.min(UPLOAD_CHUNK_BYTES - buffered, pending.byteLength - pendingOffset);
    pending.copy(buffer, buffered, pendingOffset, pendingOffset + take);
    buffered += take;
    pendingOffset += take;
    if (pendingOffset >= pending.byteLength) {
      pending = Buffer.alloc(0);
      pendingOffset = 0;
    }
  };

  try {
    for (;;) {
      if (totalWritten + unsent() > sizeBytes) {
        throw validationError(`uploadFileChunked received more data than sizeBytes (${sizeBytes} bytes) declared`);
      }
      const completesTheFile = totalWritten + BIG_CHUNK === sizeBytes;
      if (buffered >= UPLOAD_CHUNK_BYTES && (!completesTheFile || sourceExhausted)) {
        yield emit(UPLOAD_CHUNK_BYTES);
        continue;
      }
      if (pendingOffset < pending.byteLength) {
        drainPending();
        continue;
      }
      if (!sourceExhausted) {
        let result: IteratorResult<Uint8Array>;
        try {
          result = await iterator.next();
        } catch (cause) {
          if (sizeBytes > 0n && totalWritten + unsent() === sizeBytes) {
            warn(
              "the upload chunk stream failed after every declared byte had been read; completing the upload and reporting the server's verdict instead",
              { error: cause, size_bytes: sizeBytes.toString() },
            );
            sourceExhausted = true;
            continue;
          }
          sourceExhausted = true; // a throwing iterator is finished; do not call return()
          throw ioError(UPLOAD_SOURCE_CONTEXT, cause);
        }
        if (result.done) {
          sourceExhausted = true;
          continue;
        }
        const piece = result.value;
        if (!(piece instanceof Uint8Array)) {
          throw ioError(UPLOAD_SOURCE_CONTEXT, new TypeError("the chunk source yielded something other than a Uint8Array"));
        }
        pending = Buffer.from(piece.buffer, piece.byteOffset, piece.byteLength);
        pendingOffset = 0;
        continue;
      }
      if (buffered > 0 || !wroteAny) {
        yield emit(buffered);
        continue;
      }
      if (totalWritten !== sizeBytes) {
        throw validationError(`uploadFileChunked sent ${totalWritten} bytes but sizeBytes declared ${sizeBytes}`);
      }
      return;
    }
  } finally {
    if (!sourceExhausted) await iterator.return?.();
  }
}

/** Convert one caller-built {@link UploadRequest} into its wire form, unchanged. */
export function toWireUploadRequest(message: UploadRequest): wire.UploadRequest {
  return {
    tenant_id: message.tenantId ?? "",
    bucket: message.bucket ?? "",
    file_id: message.fileId ?? "",
    size_bytes: (message.sizeBytes ?? 0n).toString(),
    content_type: message.contentType ?? "",
    checksum: Buffer.from(message.checksum ?? new Uint8Array()),
    chunk: Buffer.from(message.chunk ?? new Uint8Array()),
    request_id: message.requestId ?? "",
    created_at: message.createdAt ?? "",
    updated_at: message.updatedAt ?? "",
  };
}

export async function* toWireUploadRequests(
  requests: AsyncIterable<UploadRequest> | Iterable<UploadRequest>,
): AsyncGenerator<wire.UploadRequest> {
  for await (const message of requests) yield toWireUploadRequest(message);
}

/**
 * Hashes and counts a download as it arrives, against the size and checksum `statFile`
 * reported. The size is checked first: a truncated transfer fails both, and the byte
 * count is the more actionable report.
 */
export class VerifiedDownload {
  readonly #expectedSize: bigint;
  readonly #hash: Hash = createHash("sha256");
  #written = 0n;

  constructor(expectedSize: bigint) {
    this.#expectedSize = expectedSize;
  }

  /** Account for one chunk, throwing `sizeMismatch` the moment the total overshoots. */
  record(chunk: Uint8Array): void {
    this.#hash.update(chunk);
    this.#written += BigInt(chunk.byteLength);
    if (this.#written > this.#expectedSize) throw sizeMismatch(this.#expectedSize, this.#written);
  }

  /** Check the final size, then the digest; return the byte count. */
  finish(expectedChecksum: Uint8Array): bigint {
    if (this.#written !== this.#expectedSize) throw sizeMismatch(this.#expectedSize, this.#written);
    const digest = this.#hash.digest();
    if (Buffer.compare(digest, Buffer.from(expectedChecksum)) !== 0) {
      throw new RociaDbError(
        `downloaded file failed SHA-256 verification: the server reported ${hex(expectedChecksum)} but the bytes received hash to ${hex(digest)}`,
        { kind: "checksumMismatch", expectedChecksum: Uint8Array.from(expectedChecksum), actualChecksum: Uint8Array.from(digest) },
      );
    }
    return this.#written;
  }
}

function sizeMismatch(expected: bigint, actual: bigint): RociaDbError {
  return new RociaDbError(`downloaded file is ${actual} bytes but the server reported ${expected}`, {
    kind: "sizeMismatch",
    expectedSize: expected,
    actualSize: actual,
  });
}

/** Where a verified download writes, behind one interface for both stream flavours. */
export interface ChunkSink {
  write(chunk: Uint8Array): Promise<void>;
  flush(): Promise<void>;
  release(): void;
}

/**
 * Adapt a Node.js `Writable` or a WHATWG `WritableStream`. Each write waits until the
 * writer has accepted the chunk, so a slow writer applies backpressure to the download.
 * A failure is `kind: "io"` with context `"writing the downloaded file"`. The writer is
 * neither ended nor closed: it is the caller's.
 */
export function chunkSinkFor(writer: DownloadWriter): ChunkSink {
  if (typeof (writer as WritableStream<Uint8Array>).getWriter === "function") {
    const streamWriter = (writer as WritableStream<Uint8Array>).getWriter();
    return {
      async write(chunk) {
        try {
          await streamWriter.ready;
          await streamWriter.write(chunk);
        } catch (cause) {
          throw ioError(DOWNLOAD_WRITE_CONTEXT, cause);
        }
      },
      async flush() {
        try {
          await streamWriter.ready;
        } catch (cause) {
          throw ioError(DOWNLOAD_WRITE_CONTEXT, cause);
        }
      },
      release() {
        streamWriter.releaseLock();
      },
    };
  }
  const writable = writer as NodeJS.WritableStream;
  let streamError: unknown;
  // Without a listener of our own, an 'error' the writer emits while we drive it would be
  // an uncaught exception; the failure is reported through the rejected write instead.
  const onError = (error: unknown): void => {
    streamError ??= error;
  };
  writable.on("error", onError);
  return {
    write(chunk) {
      if (streamError !== undefined) return Promise.reject(ioError(DOWNLOAD_WRITE_CONTEXT, streamError));
      return new Promise<void>((resolve, reject) => {
        try {
          writable.write(chunk, (error?: Error | null) => {
            const failure = error ?? streamError;
            if (failure) reject(ioError(DOWNLOAD_WRITE_CONTEXT, failure));
            else resolve();
          });
        } catch (cause) {
          reject(ioError(DOWNLOAD_WRITE_CONTEXT, cause));
        }
      });
    },
    async flush() {
      if (streamError !== undefined) throw ioError(DOWNLOAD_WRITE_CONTEXT, streamError);
    },
    release() {
      writable.removeListener("error", onError);
    },
  };
}
