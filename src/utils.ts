import type { Metadata, ServiceError, status } from "@grpc/grpc-js";
import { decodeError, encodeError, RociaDbError, validationError } from "./errors.js";
import type { PageRequest } from "./proto.js";

/** Page size used when the caller does not provide one. */
export const DEFAULT_PAGE_SIZE = 20;
/** Maximum concurrent in-flight requests for batch operations and neighbor fan-outs. */
export const CONCURRENT_REQUESTS = 10;
const MAX_UINT32 = 4_294_967_295;

export function encodeJson(value: unknown, context: string): Buffer {
  let text: string | undefined;
  try {
    text = JSON.stringify(value);
  } catch (cause) {
    throw encodeError(context, cause);
  }
  if (text === undefined) {
    throw encodeError(context, new TypeError(`${typeof value} is not representable as JSON`));
  }
  return Buffer.from(text);
}

export function decodeJson<T>(value: Uint8Array, context: string): T {
  try {
    return JSON.parse(Buffer.from(value).toString("utf8")) as T;
  } catch (cause) {
    throw decodeError(context, cause instanceof Error ? cause.message : String(cause), cause);
  }
}

/** Map the protobuf empty-string cursor to `undefined`. */
export function nonEmpty(cursor: string | undefined): string | undefined {
  return cursor ? cursor : undefined;
}

/**
 * Build a `PageRequest`, applying the SDK's default page size of 20.
 *
 * The SDK always sends an explicit limit, so the page size a caller gets never depends on
 * the server's own default. A limit of zero (which the server rejects) or one that is not
 * an integer in the `uint32` range is refused here, before any network call. The server's
 * own ceiling (`limits.max_page_size`, 200 by default) is configurable server-side and
 * deliberately not duplicated: any positive limit is forwarded and the server decides.
 */
export function pageRequest(limit: number | undefined, cursor: string | undefined): PageRequest {
  const resolved = limit ?? DEFAULT_PAGE_SIZE;
  if (!Number.isInteger(resolved) || resolved <= 0 || resolved > MAX_UINT32) {
    throw validationError("page limit must be an integer greater than zero");
  }
  return { limit: resolved, cursor: cursor ?? "" };
}

/** Parse a wire `uint64` (a decimal string under `longs: String`) into a bigint. */
export function parseUint64(value: string, field: string): bigint {
  try {
    return BigInt(value);
  } catch (cause) {
    throw decodeError(field, `invalid protobuf uint64 value ${JSON.stringify(value)}`, cause);
  }
}

/** Wrap a failed gRPC call as a `kind: "status"` {@link RociaDbError}. */
export function rpcError(operation: string, cause: unknown): RociaDbError {
  // grpc-js normally supplies a ServiceError, but this must not assume an object is
  // present before reading its fields.
  const serviceError = (cause ?? undefined) as Partial<ServiceError> | undefined;
  const details = typeof serviceError?.details === "string" && serviceError.details !== ""
    ? serviceError.details
    : cause instanceof Error
      ? cause.message
      : String(cause);
  return new RociaDbError(`${operation}: ${details}`, {
    kind: "status",
    cause,
    operation,
    code: typeof serviceError?.code === "number" ? (serviceError.code as status) : undefined,
    reason: extractReason(serviceError?.metadata),
  });
}

/** Read the server's `reason` trailing metadata. */
function extractReason(metadata: Metadata | null | undefined): string | undefined {
  const value = typeof metadata?.get === "function" ? metadata.get("reason")[0] : undefined;
  if (typeof value === "string") return value;
  return Buffer.isBuffer(value) ? value.toString("utf8") : undefined;
}

/**
 * Run `mapper` over `values` with at most `concurrency` calls in flight, preserving
 * order. As soon as one call rejects, every other in-flight call is cancelled through the
 * `AbortSignal` passed to `mapper`, and the first error is rethrown.
 */
export async function mapConcurrent<Input, Output>(
  values: readonly Input[],
  concurrency: number,
  mapper: (value: Input, index: number, signal: AbortSignal) => Promise<Output>,
): Promise<Output[]> {
  const output = new Array<Output>(values.length);
  let next = 0;
  let failed = false;
  let firstError: unknown;
  const controller = new AbortController();
  async function worker(): Promise<void> {
    while (!failed && next < values.length) {
      const index = next++;
      try {
        output[index] = await mapper(values[index]!, index, controller.signal);
      } catch (error) {
        if (!failed) {
          failed = true;
          firstError = error;
          controller.abort();
        }
        return;
      }
    }
  }
  await Promise.all(Array.from({ length: Math.min(concurrency, values.length) }, () => worker()));
  if (failed) throw firstError;
  return output;
}

/** Group `items` by `key`, keeping each group's items in their original order. */
export function groupPreservingOrder<T>(items: readonly T[], key: (item: T) => string): T[][] {
  const groups = new Map<string, T[]>();
  for (const item of items) {
    const name = key(item);
    const group = groups.get(name);
    if (group) group.push(item);
    else groups.set(name, [item]);
  }
  return [...groups.values()];
}
