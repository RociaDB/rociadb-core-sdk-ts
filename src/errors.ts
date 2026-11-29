import { status } from "@grpc/grpc-js";

/**
 * Why a {@link RociaDbError} happened — the TypeScript spelling of the Rust SDK's
 * `RociaDbError` variants, one value per variant:
 *
 * | `kind` | Rust variant | Meaning |
 * | --- | --- | --- |
 * | `"status"` | `Status` | The server (or the transport, after the client was built) answered with a non-OK gRPC status. {@link RociaDbError.code} and {@link RociaDbError.reason} are set. |
 * | `"config"` | `Config` | A configuration mistake: a missing or malformed host, a missing `AUTH_*` value, a zero timeout or a zero `maxFileBytes`. |
 * | `"connection"` | `Connection` | The initial dial failed. Once a client exists, a lost connection arrives as a `"status"` error carrying `UNAVAILABLE` instead. |
 * | `"auth"` | `Auth` | Fetching an OAuth2 token failed. |
 * | `"encode"` | `Encode` | A value could not be serialized to JSON. |
 * | `"decode"` | `Decode` | A response could not be decoded: bad JSON, a malformed `uint64`, ids that do not pair with documents, or an unreadable {@link FileTimestamp}. |
 * | `"io"` | `Io` | An I/O handle the caller supplied failed: an upload chunk source that threw, or a download writer that refused bytes. {@link RociaDbError.context} says which. |
 * | `"validation"` | `Validation` | A client-side rule on one call's arguments: a bad page limit, an oversized file, a checksum of the wrong length, a chunk source whose size disagrees with `sizeBytes`. |
 * | `"checksumMismatch"` | `ChecksumMismatch` | A verified download hashed to something other than the stored checksum. |
 * | `"sizeMismatch"` | `SizeMismatch` | A verified download delivered a different number of bytes than the stored size. |
 *
 * Narrowing on `error.kind` gets the exhaustiveness check the Rust SDK gets from a
 * `match`. Like the Rust enum (which is `#[non_exhaustive]`), the set may grow in a minor
 * release, so a `switch` should keep a `default` branch.
 */
export type RociaDbErrorKind =
  | "status"
  | "config"
  | "connection"
  | "auth"
  | "encode"
  | "decode"
  | "io"
  | "validation"
  | "checksumMismatch"
  | "sizeMismatch";

/** Construction options for {@link RociaDbError}. */
export interface RociaDbErrorOptions {
  kind: RociaDbErrorKind;
  cause?: unknown;
  /** The gRPC status code, for `kind: "status"`. */
  code?: status;
  /** The server's `reason` trailing metadata, for `kind: "status"`. */
  reason?: string;
  /** The operation that failed, for `kind: "status"` (for example `"failed to load document"`). */
  operation?: string;
  /** What was being encoded, decoded or read/written, for `"encode"`, `"decode"` and `"io"`. */
  context?: string;
  /** The stored size, for `kind: "sizeMismatch"`. */
  expectedSize?: bigint;
  /** The size actually received, for `kind: "sizeMismatch"`. */
  actualSize?: bigint;
  /** The stored checksum, for `kind: "checksumMismatch"`. */
  expectedChecksum?: Uint8Array;
  /** The digest of the bytes actually received, for `kind: "checksumMismatch"`. */
  actualChecksum?: Uint8Array;
}

/**
 * The one error class the SDK throws.
 *
 * A single class (rather than a hierarchy) so an `instanceof RociaDbError` check never
 * breaks; {@link kind} carries the cause. For gRPC failures (`kind === "status"`),
 * {@link code} holds the grpc-js status code, {@link reason} the server's `reason`
 * trailing metadata, and `cause` the original `ServiceError`.
 *
 * The `reason` values the server sends are `invalid_argument`, `not_found`,
 * `already_exists`, `permission_denied`, `unauthenticated` and `internal`, plus, from
 * rocia-db 1.0.0: `tenant_purging`, `installation_purging` and `installation_purged`
 * (`FAILED_PRECONDITION`), `storage_quota_exceeded` and `disk_full`
 * (`RESOURCE_EXHAUSTED`), and `write_timeout`, `storage_unavailable` and
 * `purge_marks_stale` (`UNAVAILABLE`). A client-side `DEADLINE_EXCEEDED` (from
 * {@link RociaDbBuilder.requestTimeout}) carries no `reason`.
 */
export class RociaDbError extends Error {
  readonly kind: RociaDbErrorKind;
  readonly code?: status;
  readonly reason?: string;
  readonly operation?: string;
  readonly context?: string;
  readonly expectedSize?: bigint;
  readonly actualSize?: bigint;
  readonly expectedChecksum?: Uint8Array;
  readonly actualChecksum?: Uint8Array;

  constructor(message: string, options: RociaDbErrorOptions) {
    super(message, { cause: options.cause });
    this.name = "RociaDbError";
    this.kind = options.kind;
    this.code = options.code;
    this.reason = options.reason;
    this.operation = options.operation;
    this.context = options.context;
    this.expectedSize = options.expectedSize;
    this.actualSize = options.actualSize;
    this.expectedChecksum = options.expectedChecksum;
    this.actualChecksum = options.actualChecksum;
  }

  /**
   * `UNAUTHENTICATED`: the token was rejected. Every unary RPC has already refreshed the
   * token and retried once by the time a caller sees this, so it means the refreshed
   * credential was rejected too.
   */
  isUnauthenticated(): boolean {
    return this.code === status.UNAUTHENTICATED;
  }

  /** `PERMISSION_DENIED`: the token is valid but lacks the scope; refreshing will not help. */
  isPermissionDenied(): boolean {
    return this.code === status.PERMISSION_DENIED;
  }

  /**
   * `ALREADY_EXISTS` — for example a second edge on a `(from, label, to)` triplet that
   * another edge id already holds.
   */
  isAlreadyExists(): boolean {
    return this.code === status.ALREADY_EXISTS;
  }

  /** `ABORTED`: a write conflict the server expects every caller to replay; see {@link RociaDbClient.retry}. */
  isAborted(): boolean {
    return this.code === status.ABORTED;
  }

  /** `NOT_FOUND`: the document, node, edge or file does not exist. */
  isNotFound(): boolean {
    return this.code === status.NOT_FOUND;
  }

  /** `INVALID_ARGUMENT`: the server refused the request's arguments. */
  isInvalidArgument(): boolean {
    return this.code === status.INVALID_ARGUMENT;
  }
}

export function configError(message: string, cause?: unknown): RociaDbError {
  return new RociaDbError(message, { kind: "config", cause });
}

export function validationError(message: string): RociaDbError {
  return new RociaDbError(message, { kind: "validation" });
}

export function decodeError(context: string, detail: string, cause?: unknown): RociaDbError {
  return new RociaDbError(`failed to decode ${context}: ${detail}`, { kind: "decode", context, cause });
}

export function encodeError(context: string, cause: unknown): RociaDbError {
  return new RociaDbError(`failed to encode ${context}: ${describe(cause)}`, {
    kind: "encode",
    context,
    cause,
  });
}

export function ioError(context: string, cause: unknown): RociaDbError {
  return new RociaDbError(`${context} failed: ${describe(cause)}`, { kind: "io", context, cause });
}

export function hex(bytes: Uint8Array): string {
  return Buffer.from(bytes).toString("hex");
}

export function describe(cause: unknown): string {
  return cause instanceof Error ? cause.message : String(cause);
}
