import { debuglog } from "node:util";

/**
 * The SDK's logging, following the Rust SDK's policy: one `debug` line per RPC with its
 * identifying fields and no payloads, and `warn` only for an error the SDK ran into on
 * its own behalf and then carried on without (the result the caller sees says nothing
 * about it). Never a token, a client secret, a client id or a token URL.
 *
 * Debug lines go through `util.debuglog("rociadb")`, so they are silent unless the
 * process runs with `NODE_DEBUG=rociadb`. Warnings go to `console.warn`.
 */
const debugLog = debuglog("rociadb");

export function debug(message: string, fields: Record<string, unknown> = {}): void {
  if (!debugLog.enabled) return;
  const rendered = Object.entries(fields)
    .map(([key, value]) => `${key}=${typeof value === "string" ? JSON.stringify(value) : String(value)}`)
    .join(" ");
  debugLog(rendered ? `${message} ${rendered}` : message);
}

export function warn(message: string, fields: Record<string, unknown> = {}): void {
  const rendered = Object.entries(fields)
    .map(([key, value]) => `${key}=${value instanceof Error ? JSON.stringify(value.message) : JSON.stringify(value)}`)
    .join(" ");
  console.warn(`rociadb: ${message}${rendered ? ` ${rendered}` : ""}`);
}
