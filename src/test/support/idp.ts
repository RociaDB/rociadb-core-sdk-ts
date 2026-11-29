/**
 * A mock OAuth2 client-credentials identity provider served by `node:http` on 127.0.0.1.
 * Each successful request mints `token-<n>`; failures and response bodies are scriptable.
 */
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";

export class MockIdp {
  /** Number of token requests received. */
  requests = 0;
  /** Lifetime reported in `expires_in`; `undefined` omits the field. */
  expiresIn: unknown = 600;
  /** HTTP status for the next `failures` requests. */
  failures = 0;
  failureStatus = 500;
  /** Delay before answering, in milliseconds. */
  delayMs = 0;
  /** The last form body received. */
  lastForm?: URLSearchParams;
  /** Called with each minted token. */
  onToken?: (token: string) => void;
  #server?: Server;
  url = "";

  async start(): Promise<string> {
    const server = createServer((request, response) => {
      let body = "";
      request.on("data", (chunk: Buffer) => {
        body += chunk.toString();
      });
      request.on("end", () => {
        this.requests += 1;
        this.lastForm = new URLSearchParams(body);
        const answer = (): void => {
          if (this.failures > 0) {
            this.failures -= 1;
            response.writeHead(this.failureStatus).end("nope");
            return;
          }
          const token = `token-${this.requests}`;
          this.onToken?.(token);
          const payload: Record<string, unknown> = { access_token: token, token_type: "Bearer" };
          if (this.expiresIn !== undefined) payload.expires_in = this.expiresIn;
          response.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify(payload));
        };
        if (this.delayMs > 0) setTimeout(answer, this.delayMs);
        else answer();
      });
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    this.#server = server;
    this.url = `http://127.0.0.1:${(server.address() as AddressInfo).port}/token`;
    return this.url;
  }

  async stop(): Promise<void> {
    const server = this.#server;
    if (!server) return;
    server.closeAllConnections();
    await new Promise<void>((resolve) => server.close(() => resolve()));
  }
}
