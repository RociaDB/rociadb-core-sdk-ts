import { randomInt } from "node:crypto";
import { status } from "@grpc/grpc-js";
import { RociaDbError } from "./errors.js";
import { debug } from "./log.js";
import type { RetryPolicy } from "./types.js";

const DEFAULT_MAX_ATTEMPTS = 3;
const DEFAULT_BASE_DELAY_MS = 100;
const DEFAULT_MAX_DELAY_MS = 2_000;

/** A {@link RetryPolicy} with every default applied. */
export interface ResolvedRetryPolicy {
  maxAttempts: number;
  baseDelayMs: number;
  maxDelayMs: number;
  retryUnavailable: boolean;
}

export function resolveRetryPolicy(policy: RetryPolicy = {}): ResolvedRetryPolicy {
  return {
    maxAttempts: Math.max(1, Math.floor(policy.maxAttempts ?? DEFAULT_MAX_ATTEMPTS)),
    baseDelayMs: Math.max(0, policy.baseDelayMs ?? DEFAULT_BASE_DELAY_MS),
    maxDelayMs: Math.max(0, policy.maxDelayMs ?? DEFAULT_MAX_DELAY_MS),
    retryUnavailable: policy.retryUnavailable ?? false,
  };
}

/** The ceiling of the delay before retry number `retry` (0-based): `base * 2^retry`, capped. */
export function delayCeiling(policy: ResolvedRetryPolicy, retry: number): number {
  return Math.min(policy.baseDelayMs * 2 ** Math.min(retry, 52), policy.maxDelayMs);
}

/** A uniformly random duration in `[0, capMs]` ("full jitter"). */
export function fullJitter(capMs: number): number {
  if (!(capMs > 0)) return 0;
  return (randomInt(0, 2 ** 48 - 1) / (2 ** 48 - 2)) * capMs;
}

/** Whether `error` is one `policy` replays: `ABORTED`, and `UNAVAILABLE` when enabled. */
export function shouldRetry(policy: ResolvedRetryPolicy, error: unknown): boolean {
  if (!(error instanceof RociaDbError)) return false;
  return error.isAborted() || (policy.retryUnavailable && error.code === status.UNAVAILABLE);
}

export async function retryWith<T>(policy: RetryPolicy, operation: () => Promise<T>): Promise<T> {
  const resolved = resolveRetryPolicy(policy);
  for (let retry = 0; ; retry += 1) {
    try {
      return await operation();
    } catch (error) {
      if (retry + 1 >= resolved.maxAttempts || !shouldRetry(resolved, error)) throw error;
      const delayMs = fullJitter(delayCeiling(resolved, retry));
      debug("retrying a retryable upstream status", {
        attempt: retry + 1,
        max_attempts: resolved.maxAttempts,
        delay_ms: Math.round(delayMs),
        code: (error as RociaDbError).code,
      });
      await new Promise((resolve) => setTimeout(resolve, delayMs));
    }
  }
}
