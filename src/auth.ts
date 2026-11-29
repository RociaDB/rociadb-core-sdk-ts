/**
 * OAuth2 client-credentials authentication: the standalone token fetch, and the
 * {@link TokenManager} that caches a token and keeps it fresh.
 *
 * {@link RociaDbBuilder.build} sets all of this up on its own; reach for this module only
 * to drive tokens yourself.
 */
import { Metadata } from "@grpc/grpc-js";
import { describe, RociaDbError } from "./errors.js";
import { warn } from "./log.js";
import { fullJitter } from "./retry.js";
import type { ClientCredentials } from "./types.js";

/** A `fetch`-compatible function, injectable for tests. */
export type FetchLike = typeof fetch;

/** Lifetime assumed for a token whose response carries no `expires_in`. */
const ASSUMED_EXPIRES_IN_SECS = 300;
const DEFAULT_TOKEN_TYPE = "Bearer";
/** The shortest interval the background refresh is ever scheduled at. */
const MIN_REFRESH_INTERVAL_MS = 5_000;
const REFRESH_RETRY_BASE_DELAY_MS = 1_000;
const REFRESH_RETRY_MAX_DELAY_MS = 30_000;
/**
 * Overall deadline on one token request. An IdP that accepts the connection and never
 * answers would otherwise hang `build()` — and every later refresh — forever.
 */
export const DEFAULT_TOKEN_REQUEST_TIMEOUT_MS = 30_000;

/** A successful OAuth2 client-credentials token response. */
export interface TokenResponse {
  accessToken: string;
  /**
   * Lifetime in whole seconds. A fractional value or a numeric string is accepted and
   * truncated; when the IdP omits it, 300 seconds is assumed (with a warning).
   */
  expiresIn: number;
  /** Token type, `"Bearer"` when the IdP omits it. Its case is preserved. */
  tokenType: string;
}

/** Options for {@link fetchToken} and {@link TokenManager.create}. */
export interface TokenRequestOptions {
  /** `fetch` implementation to use. Defaults to the global `fetch`. */
  fetch?: FetchLike;
  /** Deadline on each token request, in milliseconds. Defaults to 30 000. */
  requestTimeoutMs?: number;
}

/**
 * Fetch one OAuth2 client-credentials token, outside of any {@link TokenManager}.
 *
 * A non-`https` token URL is allowed (for a local IdP) but warned about, since the
 * credentials and the token then travel in cleartext. Every failure is a
 * {@link RociaDbError} with `kind: "auth"`; no error message names the token URL.
 */
export async function fetchToken(
  credentials: ClientCredentials,
  options: TokenRequestOptions = {},
): Promise<TokenResponse> {
  if (!credentials.tokenUrl.toLowerCase().startsWith("https://")) {
    warn(
      "fetching an OAuth2 token over a non-https token_url; client credentials and the access token will be sent in cleartext",
    );
  }
  const fetchImplementation = options.fetch ?? fetch;
  const body = new URLSearchParams({
    grant_type: "client_credentials",
    client_id: credentials.clientId,
    client_secret: credentials.clientSecret,
  });
  let response: Response;
  try {
    response = await fetchImplementation(credentials.tokenUrl, {
      method: "POST",
      headers: { "content-type": "application/x-www-form-urlencoded" },
      body,
      signal: AbortSignal.timeout(options.requestTimeoutMs ?? DEFAULT_TOKEN_REQUEST_TIMEOUT_MS),
    });
  } catch (cause) {
    throw new RociaDbError(`token request failed: ${describe(cause)}`, { kind: "auth", cause });
  }
  if (!response.ok) {
    throw new RociaDbError(`token endpoint returned error: HTTP ${response.status}`, { kind: "auth" });
  }
  let raw: unknown;
  try {
    raw = await response.json();
  } catch (cause) {
    throw new RociaDbError("failed to parse token response: not valid JSON", { kind: "auth", cause });
  }
  return parseTokenResponse(raw);
}

/**
 * Validate a decoded token response leniently: `access_token` is required, `expires_in`
 * may be a whole or fractional number or either written as a string, and `token_type`
 * defaults to `"Bearer"`. Exported for unit testing.
 */
export function parseTokenResponse(raw: unknown): TokenResponse {
  const invalid = (detail: string): RociaDbError =>
    new RociaDbError(`failed to parse token response: ${detail}`, { kind: "auth" });
  if (typeof raw !== "object" || raw === null) throw invalid("not a JSON object");
  const record = raw as Record<string, unknown>;
  if (typeof record.access_token !== "string" || record.access_token === "") {
    throw invalid("missing access_token");
  }
  let expiresIn: number;
  if (record.expires_in === undefined || record.expires_in === null) {
    warn("the token response omitted expires_in; assuming a short lifetime and refreshing on that cadence", {
      assumed_expires_in_secs: ASSUMED_EXPIRES_IN_SECS,
    });
    expiresIn = ASSUMED_EXPIRES_IN_SECS;
  } else {
    const seconds = expiresInSeconds(record.expires_in);
    if (seconds === undefined) {
      throw invalid("expires_in must be a non-negative number of seconds");
    }
    expiresIn = seconds;
  }
  let tokenType = DEFAULT_TOKEN_TYPE;
  if (record.token_type !== undefined && record.token_type !== null) {
    if (typeof record.token_type !== "string") throw invalid("token_type must be a string");
    tokenType = record.token_type;
  }
  return { accessToken: record.access_token, expiresIn, tokenType };
}

function expiresInSeconds(value: unknown): number | undefined {
  const number =
    typeof value === "number"
      ? value
      : typeof value === "string" && value.trim() !== ""
        ? Number(value.trim())
        : Number.NaN;
  return Number.isFinite(number) && number >= 0 ? Math.trunc(number) : undefined;
}

/**
 * Stops a background refresh started with {@link TokenManager.spawnRefresh}. The refresh
 * timer never keeps the process alive on its own, so forgetting to stop it does not hang
 * a script; {@link RociaDbClient.close} stops the client's.
 */
export class TokenRefreshGuard {
  readonly #stop: () => void;

  /** @internal */
  constructor(stop: () => void) {
    this.#stop = stop;
  }

  /** Stop the background refresh. Idempotent. */
  stop(): void {
    this.#stop();
  }
}

/**
 * Fetches, caches and refreshes OAuth2 client-credentials bearer tokens.
 *
 * {@link refreshNow} coalesces concurrent callers into one fetch: a caller arriving while
 * a refresh is in flight shares that refresh's outcome, its failure included, and one
 * arriving after it settled makes its own — so a failing IdP never wedges the manager.
 * The cached token is only ever replaced by a successful refresh.
 */
export class TokenManager {
  readonly #credentials: ClientCredentials;
  readonly #options: TokenRequestOptions;
  #authorization: string;
  #fetchedAt: number;
  #expiresInSecs: number;
  #inFlight?: Promise<void>;
  #wake?: () => void;

  private constructor(credentials: ClientCredentials, options: TokenRequestOptions, token: TokenResponse) {
    this.#credentials = { ...credentials };
    this.#options = options;
    this.#authorization = `${token.tokenType} ${token.accessToken}`;
    this.#fetchedAt = Date.now();
    this.#expiresInSecs = token.expiresIn;
  }

  /** Fetch the first token and return a manager holding it. */
  static async create(credentials: ClientCredentials, options: TokenRequestOptions = {}): Promise<TokenManager> {
    const token = await fetchToken(credentials, options);
    return new TokenManager(credentials, options, token);
  }

  /**
   * How often the background refresh should run, in milliseconds: two thirds of the
   * current token's lifetime, floored at five seconds and kept below the lifetime itself.
   */
  refreshInterval(): number {
    const withMargin = Math.floor((this.#expiresInSecs * 2) / 3) * 1_000;
    const floored = Math.max(withMargin, MIN_REFRESH_INTERVAL_MS);
    const ceiling = Math.max(this.#expiresInSecs - 1, 1) * 1_000;
    return Math.min(floored, ceiling);
  }

  /** Outgoing gRPC metadata carrying the cached `authorization` header. */
  metadata(): Metadata {
    const metadata = new Metadata();
    metadata.set("authorization", this.#authorization);
    return metadata;
  }

  /**
   * Refresh the token only when less than `marginMs` of its advertised lifetime is left,
   * and return immediately otherwise. A refresh that is due goes through
   * {@link refreshNow}, so concurrent callers are still coalesced.
   */
  async ensureFresh(marginMs: number): Promise<void> {
    const remaining = this.#expiresInSecs * 1_000 - (Date.now() - this.#fetchedAt);
    if (remaining >= marginMs) return;
    await this.refreshNow();
  }

  /** Fetch a new token now, coalesced with any refresh already in flight. */
  refreshNow(): Promise<void> {
    if (this.#inFlight) return this.#inFlight;
    const attempt = (async () => {
      const token = await fetchToken(this.#credentials, this.#options);
      this.#authorization = `${token.tokenType} ${token.accessToken}`;
      this.#fetchedAt = Date.now();
      this.#expiresInSecs = token.expiresIn;
    })();
    this.#inFlight = attempt;
    const clear = (): void => {
      if (this.#inFlight === attempt) this.#inFlight = undefined;
    };
    attempt.then(clear, clear);
    return attempt;
  }

  /**
   * Mark the cached token stale without waiting for a new one: wake the background
   * refresh (see {@link spawnRefresh}) so it refreshes at the next opportunity. Returns
   * immediately; a no-op when no background refresh is running.
   */
  requestRefresh(): void {
    this.#wake?.();
  }

  /**
   * Start refreshing the token in the background: first after `intervalMs` (floored at
   * one second), then every {@link refreshInterval} after each success. A failed refresh
   * is reported as a warning and retried with exponential, jittered backoff (roughly 1 s,
   * 2 s, 4 s, 8 s, 16 s, then 30 s) until one succeeds. {@link requestRefresh} wakes it.
   */
  spawnRefresh(intervalMs: number): TokenRefreshGuard {
    let stopped = false;
    let timer: NodeJS.Timeout | undefined;
    let consecutiveFailures = 0;
    const schedule = (delayMs: number): void => {
      if (stopped) return;
      clearTimeout(timer);
      timer = setTimeout(() => void run(false), delayMs);
      timer.unref();
    };
    const run = async (requested: boolean): Promise<void> => {
      if (stopped) return;
      clearTimeout(timer);
      try {
        await this.refreshNow();
        consecutiveFailures = 0;
        schedule(this.refreshInterval());
      } catch (error) {
        const retryInMs = jitteredRetryBackoff(consecutiveFailures);
        consecutiveFailures += 1;
        warn("token refresh failed; retrying with backoff", {
          error,
          requested,
          consecutive_failures: consecutiveFailures,
          retry_in_ms: retryInMs,
        });
        schedule(retryInMs);
      }
    };
    const wake = (): void => void run(true);
    this.#wake = wake;
    schedule(Math.max(Number.isFinite(intervalMs) ? intervalMs : 0, 1_000));
    return new TokenRefreshGuard(() => {
      stopped = true;
      clearTimeout(timer);
      if (this.#wake === wake) this.#wake = undefined;
    });
  }
}

function jitteredRetryBackoff(attempt: number): number {
  const ceiling = Math.min(REFRESH_RETRY_BASE_DELAY_MS * 2 ** Math.min(attempt, 30), REFRESH_RETRY_MAX_DELAY_MS);
  const lowerHalf = ceiling / 2;
  return Math.round(lowerHalf + fullJitter(ceiling - lowerHalf));
}
