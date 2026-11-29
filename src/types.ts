import type { FileTimestamp, TimestampInput } from "./timestamp.js";

export type JsonPrimitive = string | number | boolean | null;
export type JsonValue = JsonPrimitive | JsonValue[] | { [key: string]: JsonValue };

/**
 * One page of listed items with the cursor for the next page.
 *
 * Returned by every paginated read except the three document reads that also report a
 * total, which return {@link DocumentPage}. `nextCursor` is `undefined` once the server
 * has no further page — **the only end-of-list signal**: a page can legitimately be short
 * or empty mid-listing. The cursor is opaque and must be passed back unchanged.
 */
export interface Page<T> {
  /** The items on this page, in the order the server returned them. */
  items: T[];
  /** Cursor for the page after this one, or `undefined` on the last page. */
  nextCursor?: string;
}

/**
 * One page of document results, with the total number of documents matching the request
 * (before pagination).
 *
 * The cost of `totalCount` differs between the three methods that produce it:
 * {@link RociaDbClient.listDocuments} reads a per-collection counter (free);
 * {@link RociaDbClient.searchDocuments} counts the matching field-index entries; and
 * {@link RociaDbClient.queryDocuments} only knows it after filtering the complete
 * candidate set, so it is expensive on every call — fetch it once and cache it.
 */
export interface DocumentPage<T> extends Page<T> {
  /**
   * Total number of documents matching the request, before pagination. It describes the
   * same instant as `items`, but nothing is promised from one call to the next. A bigint
   * preserves the full protobuf `uint64` range.
   */
  totalCount: bigint;
  /**
   * The id each document is stored under: `ids[i]` names `items[i]`. The id lives in the
   * document's key, not its body, so this is the only way to learn it for a document
   * whose JSON does not repeat it.
   *
   * **Empty when the server predates rocia-db 1.0.0**, which does not send ids; from
   * 1.0.0 on it always has the length of `items`. Any other length is refused with a
   * `kind: "decode"` error rather than pairing documents with the wrong ids.
   */
  ids: string[];
}

/** One document collection together with the number of documents it holds. */
export interface CollectionInfo {
  collection: string;
  /** A bigint preserves the full protobuf `uint64` range. */
  count: bigint;
}

/**
 * Per-call options for a write whose only tunable is its idempotency key:
 * {@link RociaDbClient.deleteDocument}, {@link RociaDbClient.putNode},
 * {@link RociaDbClient.deleteEdge} and {@link RociaDbClient.deleteFile}.
 *
 * ## Idempotency key defaults
 *
 * The server deduplicates a write on `(tenant, operation, target, requestId)`, so a
 * replay carrying the same `requestId` is recognized as the same write instead of being
 * applied twice. Supply the key yourself — and reuse it on every retry — whenever a
 * replay after a timeout must not write twice; markers expire after the server's
 * `gc.request_ttl_secs` (24 hours by default).
 *
 * Left unset, the SDK mints a fresh key on every call, which protects against a network
 * replay of one call but not against the caller issuing the same logical write twice:
 *
 * | Call | Generated `requestId` |
 * | ---- | --------------------- |
 * | `putDocument` | `put_document:{collection}:<uuid>` |
 * | `deleteDocument` | `delete_document:{collection}:<uuid>` |
 * | `putNode`, `putNodes` | `put_node:<uuid>` |
 * | `addEdge`, `addEdges` | `add_edge:<uuid>` |
 * | `deleteEdge` | `delete_edge:<uuid>` |
 * | `uploadFile`, `uploadFileChunked` | `upload_file:<uuid>` |
 * | `deleteFile` | `delete_file:<uuid>` |
 *
 * `putDocument` with a {@link NodeBinding} issues two writes and deliberately reuses the
 * one key for both: the dedup scope includes the operation, so the `PutDoc` and `PutNode`
 * markers cannot collide and replaying the whole call stays idempotent.
 * `uploadFileStream` generates nothing — it forwards what the caller put on the stream.
 */
export interface WriteOptions {
  /** Idempotency key for the write. Omit it to let the SDK generate one (see above). */
  requestId?: string;
}

/**
 * A document's graph node binding: the `label` the node id is built from and the `graph`
 * it is written to. {@link RociaDbClient.putDocument} then also upserts the node
 * `"{label}:{documentId}"`, carrying `{"collection": .., "id": ..}` as its properties.
 */
export interface NodeBinding {
  /** Label prefixed to the document id to form the node id, as `"{label}:{documentId}"`. */
  label: string;
  /** Name of the graph the node is written to. */
  graph: string;
}

/** Per-call options for {@link RociaDbClient.putDocument}. */
export interface DocumentWriteOptions extends WriteOptions {
  /** Graph node to upsert alongside the document. Omit it to write the document only. */
  nodeBinding?: NodeBinding;
}

/**
 * Supported document query operators.
 *
 * - `"eq"`: the field equals the single value given.
 * - `"in"`: the field equals any one of the values given.
 * - `"contains"`: the field contains the single value as a case-insensitive substring. A
 *   term shorter than three characters is not indexable, and the server refuses a query
 *   in which no filter is indexable with `INVALID_ARGUMENT` — pair a short term with an
 *   `"eq"` or `"in"` filter on another field.
 */
export type DocumentQueryOperator = "eq" | "in" | "contains";

/** Supported document sort directions. */
export type DocumentQuerySortDirection = "asc" | "desc";

/** One filter of a `QueryDoc` query. Every filter of a query is combined with logical AND. */
export interface DocumentQueryFilter {
  /** Name of the document field to compare. */
  field: string;
  /** How `field` is compared against `values`. */
  operator: DocumentQueryOperator;
  /**
   * Values to compare against, each serialized to JSON. `"eq"` and `"contains"` take one,
   * `"in"` takes the set to match.
   */
  values: readonly unknown[];
}

/**
 * One sort level of a `QueryDoc` query. Sort levels apply in order, and results are
 * always tie-broken by document id, so the ordering is total and stable across pages.
 */
export interface DocumentQuerySort {
  /** Name of the document field to sort on. */
  field: string;
  /** Direction to sort `field` in. */
  direction: DocumentQuerySortDirection;
}

/** One node to write with {@link RociaDbClient.putNodes}. */
export interface NodeInput<T = unknown> {
  /** Complete node id (for example `"product:sku-123"`). */
  nodeId: string;
  /** Node properties, serialized to JSON. */
  value: T;
  /** Idempotency key; see {@link WriteOptions}. */
  requestId?: string;
}

/**
 * One directed edge to write with {@link RociaDbClient.addEdge} or
 * {@link RociaDbClient.addEdges}.
 *
 * A `(from, label, to)` triplet designates at most one edge: adding a second edge id on a
 * triplet another edge already holds fails with `ALREADY_EXISTS`, while reusing the same
 * `edgeId` on its own triplet replaces its properties.
 */
export interface EdgeInput<T = unknown> {
  /** Edge id. */
  edgeId: string;
  /** Node id the edge starts from. */
  from: string;
  /** Node id the edge points to. */
  to: string;
  /** Edge label. */
  label: string;
  /** Edge properties, serialized to JSON. */
  value: T;
  /** Idempotency key; see {@link WriteOptions}. */
  requestId?: string;
}

/** One edge read back with {@link RociaDbClient.getEdge}: the same fields `addEdge` wrote. */
export interface Edge<T> {
  edgeId: string;
  from: string;
  to: string;
  label: string;
  /**
   * The edge properties alone (not the envelope that stores them), so a `getEdge` can feed
   * an `addEdge` directly. Their JSON is normalized on write (sorted keys, no whitespace).
   */
  value: T;
}

/** A raw graph neighbor, without its node payload. */
export interface Neighbor {
  nodeId: string;
  edgeId: string;
}

/** A graph neighbor together with its decoded node payload. */
export interface NeighborNode<T> extends Neighbor {
  value: T;
}

/** Metadata returned by {@link RociaDbClient.statFile}. */
export interface FileMetadata {
  /** File size in bytes; a bigint preserves the full protobuf `uint64` range. */
  sizeBytes: bigint;
  /** Content type recorded at upload. */
  contentType: string;
  /**
   * The SHA-256 digest the uploader **declared**. The server never hashed the payload to
   * check it, so it proves what the uploader claimed, not what the server stored — see
   * {@link RociaDbClient.downloadFileVerified}.
   */
  checksum: Uint8Array;
  /** When the file was created, as the server reported it. */
  createdAt: FileTimestamp;
  /** When the file was last updated, as the server reported it. */
  updatedAt: FileTimestamp;
}

/**
 * The dates to record on an upload instead of the time of the upload — a restore, or a
 * copy between installations. The server stores them as written and `statFile` returns
 * them unchanged; it refuses a value that is not RFC 3339, or a `createdAt` later than
 * `updatedAt`, with `INVALID_ARGUMENT` before any chunk is written. A server older than
 * rocia-db 1.0.0 ignores both silently. A {@link FileMetadata}'s timestamps can be passed
 * straight in.
 */
export interface FileTimestamps {
  createdAt: TimestampInput;
  updatedAt: TimestampInput;
}

/**
 * Options for {@link RociaDbClient.uploadFile}.
 *
 * Chunking is fixed at the server's 1 MiB per-message ceiling and is not configurable.
 */
export interface FileUploadOptions {
  /** Content type to record. Defaults to `application/octet-stream`. */
  contentType?: string;
  /**
   * SHA-256 digest of the bytes, exactly 32 bytes. Omit it and the SDK computes it; a
   * supplied value of any other length is a `kind: "validation"` error.
   */
  checksum?: Uint8Array;
  /** Idempotency key; see {@link WriteOptions}. */
  requestId?: string;
  /** Dates to record instead of the time of the upload. Leave unset for a new file. */
  timestamps?: FileTimestamps;
}

/**
 * Options for {@link RociaDbClient.uploadFileChunked}: the two values the server needs on
 * the first message, before any chunk has been read from the source, plus the optional
 * ones {@link FileUploadOptions} also has.
 */
export interface FileStreamUploadOptions {
  /** Exact total size of the file, in bytes. */
  sizeBytes: bigint;
  /**
   * SHA-256 digest of the whole file, exactly 32 bytes. It travels on the first message,
   * so it cannot be computed from the stream: hash the source ahead of time.
   */
  checksum: Uint8Array;
  /** Content type to record. Defaults to `application/octet-stream`. */
  contentType?: string;
  /** Idempotency key; see {@link WriteOptions}. */
  requestId?: string;
  /** Dates to record instead of the time of the upload. Leave unset for a new file. */
  timestamps?: FileTimestamps;
}

/**
 * One message of a raw, caller-built upload stream ({@link RociaDbClient.uploadFileStream}).
 *
 * Every field travels exactly as given; an omitted field is sent as its protobuf default.
 * The caller owns the whole wire contract: the first message carries `tenantId`,
 * `bucket`, `fileId`, the exact total `sizeBytes` and a 32-byte SHA-256 `checksum`; every
 * `chunk` is at most 1 MiB; and metadata on later messages is ignored by the server.
 */
export interface UploadRequest {
  tenantId?: string;
  bucket?: string;
  fileId?: string;
  sizeBytes?: bigint;
  contentType?: string;
  checksum?: Uint8Array;
  chunk?: Uint8Array;
  requestId?: string;
  /** RFC 3339 creation date to record; see {@link FileTimestamps}. */
  createdAt?: string;
  /** RFC 3339 update date to record; see {@link FileTimestamps}. */
  updatedAt?: string;
}

/**
 * Where {@link RociaDbClient.downloadFileVerifiedTo} writes: a Node.js `Writable` (a
 * `fs.WriteStream`, a socket, a `PassThrough`, ...) or a WHATWG `WritableStream`.
 */
export type DownloadWriter = NodeJS.WritableStream | WritableStream<Uint8Array>;

/**
 * Replays an operation while it fails with a retryable status; see
 * {@link RociaDbClient.retry}. Every field is optional and defaults as documented.
 */
export interface RetryPolicy {
  /** Total attempts, the first included. Defaults to 3; values below 1 count as 1. */
  maxAttempts?: number;
  /** Delay ceiling before the first retry, doubled for each further one. Defaults to 100 ms. */
  baseDelayMs?: number;
  /** Cap on any single delay ceiling. Defaults to 2 000 ms. */
  maxDelayMs?: number;
  /**
   * Also retry `UNAVAILABLE`. Off by default: a server-side `UNAVAILABLE` can follow a
   * write that landed, so only enable it for reads and for writes that carry a
   * caller-supplied `requestId`.
   */
  retryUnavailable?: boolean;
}

/** OAuth2 client-credentials configuration. */
export interface ClientCredentials {
  tokenUrl: string;
  clientId: string;
  clientSecret: string;
}
