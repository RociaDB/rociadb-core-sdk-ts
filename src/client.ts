import * as grpc from "@grpc/grpc-js";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { inspect } from "node:util";
import { DEFAULT_TOKEN_REQUEST_TIMEOUT_MS, TokenManager, type TokenRefreshGuard } from "./auth.js";
import { configError, decodeError, ioError, RociaDbError } from "./errors.js";
import {
  chunkSinkFor,
  chunkUploadRequests,
  DEFAULT_MAX_FILE_BYTES,
  rechunkUploadRequests,
  requireChecksum,
  resolveChecksum,
  toWireUploadRequests,
  uploadMetadata,
  validateFileSize,
  VerifiedDownload,
  type ChunkSink,
} from "./files.js";
import { debug, warn } from "./log.js";
import * as wire from "./proto.js";
import { retryWith } from "./retry.js";
import { FileTimestamp } from "./timestamp.js";
import type {
  ClientCredentials,
  CollectionInfo,
  DocumentPage,
  DocumentQueryFilter,
  DocumentQuerySort,
  DocumentWriteOptions,
  DownloadWriter,
  Edge,
  EdgeInput,
  FileMetadata,
  FileStreamUploadOptions,
  FileUploadOptions,
  Neighbor,
  NeighborNode,
  NodeInput,
  Page,
  RetryPolicy,
  UploadRequest,
  WriteOptions,
} from "./types.js";
import {
  CONCURRENT_REQUESTS,
  DEFAULT_PAGE_SIZE,
  decodeJson,
  encodeJson,
  groupPreservingOrder,
  mapConcurrent,
  nonEmpty,
  pageRequest,
  parseUint64,
  rpcError,
} from "./utils.js";

const DEFAULT_HOST = "http://127.0.0.1:50051";
/** Connect timeout applied when {@link RociaDbBuilder.connectTimeout} is never called. */
export const DEFAULT_CONNECT_TIMEOUT_MS = 10_000;
/**
 * How much of the cached token's lifetime must be left for a streaming call to start
 * without refreshing first. A server validates the bearer token once, when it accepts the
 * call, so this only has to cover the gap between reading the token and the server
 * checking it.
 */
const STREAMING_TOKEN_REFRESH_MARGIN_MS = 5_000;
/** Page size used while walking every neighbor page. */
const NEIGHBOR_PAGE_SIZE = 50;
const UPLOAD_OPERATION = "failed to upload file";
const DOWNLOAD_OPERATION = "failed to start file download";
const DOWNLOAD_STREAM_OPERATION = "file download stream failed";
const QUERY_OPERATORS = { eq: 1, in: 2, contains: 3 } as const;
const SORT_DIRECTIONS = { asc: 1, desc: 2 } as const;

type AuthConfig =
  | { enabled: true; tokenUrl?: string; clientId?: string; clientSecret?: string }
  | { enabled: false };

interface ClientInit {
  services: wire.ServiceClients;
  /** The channel the SDK created and so must close, or `undefined` for a caller's channel. */
  ownedChannel?: grpc.ChannelInterface;
  host: string;
  requestTimeoutMs?: number;
  maxFileBytes: bigint;
  tokenManager?: TokenManager;
  refreshGuard?: TokenRefreshGuard;
}

let createClient: (init: ClientInit) => RociaDbClient;

/**
 * Builder for {@link RociaDbClient}.
 *
 * Every setter stores its value and returns the builder, so a configuration is one chain;
 * nothing is validated until {@link build}, which can be called more than once to produce
 * several clients. Durations are in milliseconds.
 */
export class RociaDbBuilder {
  #host: string | undefined = DEFAULT_HOST;
  #auth: AuthConfig = { enabled: true };
  #connectTimeoutMs?: number;
  #requestTimeoutMs?: number;
  #tlsCredentials?: grpc.ChannelCredentials;
  #http2KeepAlive?: { intervalMs: number; timeoutMs: number };
  #maxDecodingMessageSize?: number;
  #maxFileBytes?: bigint;

  /**
   * Set the upstream host, for example `http://127.0.0.1:50051` (the default). Only a
   * scheme, host and port are accepted; a path, query string or fragment is rejected by
   * {@link build} rather than silently dropped. `https://` selects TLS.
   */
  host(host: string): this {
    this.#host = host;
    return this;
  }

  /**
   * Configure OAuth2 client credentials, overriding the `AUTH_TOKEN_URL`,
   * `AUTH_CLIENT_ID` and `AUTH_CLIENT_SECRET` environment variables {@link build} would
   * otherwise read.
   */
  authClientCredentials(tokenUrl: string, clientId: string, clientSecret: string): this {
    this.#auth = { enabled: true, tokenUrl, clientId, clientSecret };
    return this;
  }

  /**
   * Send no `authorization` metadata. For a controlled local or test deployment only:
   * {@link build} warns when it takes effect.
   */
  disableAuth(): this {
    this.#auth = { enabled: false };
    return this;
  }

  /**
   * Set the deadline for connecting to the upstream host. Defaults to 10 000 ms; zero is
   * rejected by {@link build}.
   */
  connectTimeout(timeoutMs: number): this {
    this.#connectTimeoutMs = timeoutMs;
    return this;
  }

  /**
   * Set a deadline for every unary RPC. Opt-in, with no default; zero is rejected by
   * {@link build}. An expired deadline fails the call with a `kind: "status"` error whose
   * `code` is `DEADLINE_EXCEEDED`, and the server is told the deadline so it can abandon
   * the work.
   *
   * The deadline is **per attempt**: the retry after an `UNAUTHENTICATED` gets a fresh
   * one, as does every attempt {@link RociaDbClient.retry} makes. File transfers are
   * deliberately **not** covered — not the uploads, not the downloads (the `statFile` a
   * verified download makes first is a unary RPC and is covered). A transfer's duration
   * is a property of its data rate; bound one with an `AbortSignal.timeout` of your own.
   */
  requestTimeout(timeoutMs: number): this {
    this.#requestTimeoutMs = timeoutMs;
    return this;
  }

  /**
   * Replace the TLS credentials used for an `https://` host. Without this,
   * `grpc.credentials.createSsl()` is used — Node.js' bundled root certificates. Supply
   * your own for a private CA or mTLS (`grpc.credentials.createSsl(rootCerts, key,
   * cert)`). **TLS only applies to an `https://` host**: an `http://` host stays
   * plaintext whatever is set here. No effect on {@link buildWithChannel}.
   */
  tlsConfig(credentials: grpc.ChannelCredentials): this {
    this.#tlsCredentials = credentials;
    return this;
  }

  /**
   * Send HTTP/2 keep-alive pings every `intervalMs`, closing the connection when one goes
   * `timeoutMs` unanswered, including while no RPC is in flight. Off by default. Turn it
   * on for a connection held open through something that reaps idle flows (a NAT, a
   * firewall, a load balancer). No effect on {@link buildWithChannel}.
   */
  http2KeepAlive(intervalMs: number, timeoutMs: number): this {
    this.#http2KeepAlive = { intervalMs, timeoutMs };
    return this;
  }

  /**
   * Set the largest single protobuf message the client will decode, in bytes. Left
   * unset, grpc-js' own default of 4 MiB applies. Raise it when one document, or one page
   * of documents, can exceed that. It is a memory bound: raise it to what your data
   * needs. It cannot apply to {@link buildWithChannel} — grpc-js reads it from the
   * channel — so there it is refused with `kind: "config"`: set
   * `grpc.max_receive_message_length` on the channel you create instead.
   */
  maxDecodingMessageSize(bytes: number): this {
    this.#maxDecodingMessageSize = bytes;
    return this;
  }

  /**
   * Set the largest file {@link RociaDbClient.uploadFile} and
   * {@link RociaDbClient.uploadFileChunked} will send, in bytes. Defaults to 5 GiB, the
   * default of the server setting it mirrors (`limits.max_file_bytes`). It only mirrors
   * it — the server always has the final say — so set it below the server's limit to turn
   * an oversized upload into an immediate local `kind: "validation"` error. Zero is
   * rejected by {@link build}. {@link RociaDbClient.uploadFileStream} validates nothing.
   */
  maxFileBytes(bytes: bigint | number): this {
    this.#maxFileBytes = BigInt(bytes);
    return this;
  }

  /**
   * Connect, fetch the first token, and return the client.
   *
   * With auth enabled, a background refresh then keeps the token fresh, every unary RPC
   * refreshes and retries once on `UNAUTHENTICATED`, and every streaming call refreshes
   * first when its token is nearly expired.
   *
   * Fails with `kind: "config"` for a configuration mistake (detected before any socket
   * is opened), `"connection"` when the dial fails, and `"auth"` when the IdP does.
   */
  async build(): Promise<RociaDbClient> {
    const host = this.#host;
    if (!host) throw configError("missing upstream host");
    const endpoint = endpointFromHost(host);
    const connectTimeoutMs = resolveTimeout(this.#connectTimeoutMs ?? DEFAULT_CONNECT_TIMEOUT_MS, "connect timeout");
    const settings = this.#resolveSettings();
    const options: grpc.ChannelOptions = {};
    if (this.#http2KeepAlive) {
      options["grpc.keepalive_time_ms"] = resolveTimeout(this.#http2KeepAlive.intervalMs, "keep-alive interval");
      options["grpc.keepalive_timeout_ms"] = resolveTimeout(this.#http2KeepAlive.timeoutMs, "keep-alive timeout");
      options["grpc.keepalive_permit_without_calls"] = 1;
    }
    if (this.#maxDecodingMessageSize !== undefined) {
      const size = this.#maxDecodingMessageSize;
      if (!Number.isInteger(size) || size <= 0) {
        throw configError("max decoding message size must be a positive integer");
      }
      options["grpc.max_receive_message_length"] = size;
    }
    debug("building rocia db client", { host, auth_enabled: this.#auth.enabled });
    const credentials = endpoint.tls ? (this.#tlsCredentials ?? grpc.credentials.createSsl()) : grpc.credentials.createInsecure();
    const channel = new grpc.Channel(endpoint.address, credentials, options);
    const services = wire.createServiceClients(endpoint.address, credentials, { ...options, channelOverride: channel });
    try {
      await waitForReady(services.documents, connectTimeoutMs);
    } catch (cause) {
      channel.close();
      throw new RociaDbError(`failed to connect to upstream: ${cause instanceof Error ? cause.message : String(cause)}`, {
        kind: "connection",
        cause,
      });
    }
    try {
      return await this.#finish(services, channel, host, settings);
    } catch (error) {
      channel.close();
      throw error;
    }
  }

  /**
   * Build a client on a channel the caller already has (a custom resolver, a Unix socket,
   * an in-process test server), skipping host validation and dialing. Authentication is
   * set up exactly as in {@link build}; `requestTimeout` and `maxFileBytes` still apply.
   * The TLS and keep-alive settings belong to the channel and are not applied. A
   * {@link maxDecodingMessageSize} is refused with `kind: "config"`, because grpc-js only
   * reads that limit from the channel: set `grpc.max_receive_message_length` on yours.
   * {@link RociaDbClient.close} leaves a caller's channel open.
   */
  async buildWithChannel(channel: grpc.ChannelInterface): Promise<RociaDbClient> {
    if (this.#maxDecodingMessageSize !== undefined) {
      throw configError(
        "maxDecodingMessageSize cannot apply to a caller-supplied channel: grpc-js reads the limit from the channel, so create it with the \"grpc.max_receive_message_length\" option instead",
      );
    }
    const host = this.#host ?? "<caller-supplied channel>";
    debug("building rocia db client on a caller-supplied channel", { host, auth_enabled: this.#auth.enabled });
    const settings = this.#resolveSettings();
    const services = wire.createServiceClients(channel.getTarget(), grpc.credentials.createInsecure(), {
      channelOverride: channel,
    });
    return this.#finish(services, undefined, host, settings);
  }

  #resolveSettings(): { requestTimeoutMs?: number; maxFileBytes: bigint; credentials?: ClientCredentials } {
    const requestTimeoutMs =
      this.#requestTimeoutMs === undefined ? undefined : resolveTimeout(this.#requestTimeoutMs, "request timeout");
    const maxFileBytes = this.#maxFileBytes ?? DEFAULT_MAX_FILE_BYTES;
    if (maxFileBytes <= 0n) throw configError("max file bytes must be greater than zero");
    return { requestTimeoutMs, maxFileBytes, credentials: this.#auth.enabled ? this.#credentials() : undefined };
  }

  #credentials(): ClientCredentials {
    const auth = this.#auth as Extract<AuthConfig, { enabled: true }>;
    const tokenUrl = auth.tokenUrl ?? process.env.AUTH_TOKEN_URL;
    if (!tokenUrl) throw configError("missing auth token url (set AUTH_TOKEN_URL)");
    const clientId = auth.clientId ?? process.env.AUTH_CLIENT_ID;
    if (!clientId) throw configError("missing auth client id (set AUTH_CLIENT_ID)");
    const clientSecret = auth.clientSecret ?? process.env.AUTH_CLIENT_SECRET;
    if (!clientSecret) throw configError("missing auth client secret (set AUTH_CLIENT_SECRET)");
    return { tokenUrl, clientId, clientSecret };
  }

  async #finish(
    services: wire.ServiceClients,
    ownedChannel: grpc.ChannelInterface | undefined,
    host: string,
    settings: { requestTimeoutMs?: number; maxFileBytes: bigint; credentials?: ClientCredentials },
  ): Promise<RociaDbClient> {
    let tokenManager: TokenManager | undefined;
    let refreshGuard: TokenRefreshGuard | undefined;
    if (settings.credentials) {
      debug("initializing upstream token manager", { host });
      tokenManager = await TokenManager.create(settings.credentials, {
        requestTimeoutMs: DEFAULT_TOKEN_REQUEST_TIMEOUT_MS,
      });
      const interval = tokenManager.refreshInterval();
      debug("starting background token refresh", { host, refresh_interval_ms: interval });
      refreshGuard = tokenManager.spawnRefresh(interval);
    } else {
      warn("building rocia db client with auth disabled", { host });
    }
    return createClient({
      services,
      ownedChannel,
      host,
      requestTimeoutMs: settings.requestTimeoutMs,
      maxFileBytes: settings.maxFileBytes,
      tokenManager,
      refreshGuard,
    });
  }
}

/**
 * Client for the RociaDB document, graph, file and tenant services.
 *
 * Build one with {@link RociaDbBuilder}, share it, and call {@link close} on shutdown.
 * Every method is safe to call concurrently. `util.inspect` reports the host and whether
 * auth is enabled — never a token, a client id or a secret.
 */
export class RociaDbClient {
  readonly #services: wire.ServiceClients;
  readonly #ownedChannel?: grpc.ChannelInterface;
  readonly #host: string;
  readonly #requestTimeoutMs?: number;
  readonly #maxFileBytes: bigint;
  readonly #tokenManager?: TokenManager;
  readonly #refreshGuard?: TokenRefreshGuard;

  static {
    createClient = (init) => new RociaDbClient(init);
  }

  private constructor(init: ClientInit) {
    this.#services = init.services;
    this.#ownedChannel = init.ownedChannel;
    this.#host = init.host;
    this.#requestTimeoutMs = init.requestTimeoutMs;
    this.#maxFileBytes = init.maxFileBytes;
    this.#tokenManager = init.tokenManager;
    this.#refreshGuard = init.refreshGuard;
  }

  [inspect.custom](): string {
    return `RociaDbClient { host: ${JSON.stringify(this.#host)}, authEnabled: ${this.#tokenManager !== undefined} }`;
  }

  /**
   * Stop the background token refresh and close the channel the client created. A channel
   * passed to {@link RociaDbBuilder.buildWithChannel} is left open. The client must not be
   * used afterwards.
   */
  close(): void {
    this.#refreshGuard?.stop();
    this.#ownedChannel?.close();
  }

  // ---------------------------------------------------------------------------------------
  // Authentication
  // ---------------------------------------------------------------------------------------

  /**
   * Refresh the auth token now and wait for it.
   *
   * Rarely needed: every unary RPC already refreshes and retries once on
   * `UNAUTHENTICATED`, {@link uploadFile} and the call opening a download do too, every
   * streaming call refreshes first when its token is nearly expired, and a background
   * task refreshes before expiry. What is left is out-of-band: a revoked token, a
   * credential rotation, or a {@link uploadFileChunked} / {@link uploadFileStream} that
   * failed with `UNAUTHENTICATED` (a stream handed over cannot be replayed). A no-op when
   * auth is disabled.
   */
  async refreshAuthToken(): Promise<void> {
    await this.#tokenManager?.refreshNow();
  }

  /**
   * Mark the cached token stale without waiting: wake the background refresh so it
   * refreshes at the next opportunity. Returns immediately; a no-op when auth is disabled.
   */
  invalidateAuthToken(): void {
    this.#tokenManager?.requestRefresh();
  }

  /**
   * Run `operation` and replay it while it fails with `ABORTED` (and `UNAVAILABLE` when
   * `policy.retryUnavailable` is set), waiting an exponentially increasing, fully jittered
   * delay between attempts, and rethrow the last error once the attempts run out.
   *
   * Build any idempotency key **once, outside the closure**, so every attempt carries the
   * same one.
   */
  async retry<T>(policy: RetryPolicy, operation: () => Promise<T>): Promise<T> {
    return retryWith(policy, operation);
  }

  // ---------------------------------------------------------------------------------------
  // Documents
  // ---------------------------------------------------------------------------------------

  /**
   * Create or replace one document — a **complete replacement**, not a merge: fields the
   * stored version has and `value` lacks are deleted.
   *
   * With `options.nodeBinding`, also upserts the graph node `"{label}:{documentId}"`
   * carrying `{"collection": .., "id": ..}`. The two writes are **not atomic**: the
   * document is written first, so a failed node write leaves it without its binding. Both
   * share one idempotency key, so replaying the whole call is safe.
   */
  async putDocument(
    tenantId: string,
    collection: string,
    documentId: string,
    value: unknown,
    options: DocumentWriteOptions = {},
  ): Promise<void> {
    const requestId = options.requestId ?? `put_document:${collection}:${randomUUID()}`;
    const binding = options.nodeBinding;
    // Both payloads are encoded before anything is sent.
    const nodeRequest: wire.PutNodeRequest | undefined = binding && {
      tenant_id: tenantId,
      graph: binding.graph,
      node_id: `${binding.label}:${documentId}`,
      json: encodeJson({ collection, id: documentId }, "node json"),
      request_id: requestId,
    };
    const request: wire.PutDocRequest = {
      tenant_id: tenantId,
      collection,
      id: documentId,
      json: encodeJson(value, "document json"),
      request_id: requestId,
    };
    debug("upserting document", { tenant_id: tenantId, collection, document_id: documentId, has_node_binding: !!binding });
    await this.#unary("failed to upsert document", this.#services.documents, this.#services.documents.putDoc, request);
    if (nodeRequest) {
      debug("upserting graph node binding for document", {
        tenant_id: tenantId,
        collection,
        document_id: documentId,
        graph: nodeRequest.graph,
        node_id: nodeRequest.node_id,
      });
      await this.#unary("failed to upsert graph node binding", this.#services.graph, this.#services.graph.putNode, nodeRequest);
    }
  }

  /** Fetch one document and decode its JSON. An unknown id is `NOT_FOUND`. */
  async getDocument<T = unknown>(tenantId: string, collection: string, documentId: string): Promise<T> {
    debug("loading document", { tenant_id: tenantId, collection, document_id: documentId });
    const request: wire.GetDocRequest = { tenant_id: tenantId, collection, id: documentId };
    const response = await this.#unary("failed to load document", this.#services.documents, this.#services.documents.getDoc, request);
    return decodeJson<T>(response.json, "document");
  }

  /**
   * Delete one document. **Idempotent**: deleting a document that does not exist
   * succeeds, so a wrong id is not reported — read it first when that matters.
   */
  async deleteDocument(
    tenantId: string,
    collection: string,
    documentId: string,
    options: WriteOptions = {},
  ): Promise<void> {
    debug("deleting document", { tenant_id: tenantId, collection, document_id: documentId });
    const request: wire.DeleteDocRequest = {
      tenant_id: tenantId,
      collection,
      id: documentId,
      request_id: options.requestId ?? `delete_document:${collection}:${randomUUID()}`,
    };
    await this.#unary("failed to delete document", this.#services.documents, this.#services.documents.deleteDoc, request);
  }

  /** One page of every document in `collection` (`ListDoc`). Its `totalCount` is free. */
  async listDocuments<T = unknown>(
    tenantId: string,
    collection: string,
    limit?: number,
    cursor?: string,
  ): Promise<DocumentPage<T>> {
    debug("listing documents", { tenant_id: tenantId, collection, limit: limit ?? DEFAULT_PAGE_SIZE, cursor: cursor ?? "" });
    const request: wire.ListDocRequest = { tenant_id: tenantId, collection, page: pageRequest(limit, cursor) };
    const response = await this.#unary("failed to list documents", this.#services.documents, this.#services.documents.listDoc, request);
    return decodeDocumentPage<T>(response, "listed documents");
  }

  /**
   * Find documents whose `searchField` equals `value`, serialized to JSON (`FindByField`).
   * Its `totalCount` is a count over the matching field-index entries.
   */
  async searchDocuments<T = unknown>(
    tenantId: string,
    collection: string,
    searchField: string,
    value: unknown,
    limit?: number,
    cursor?: string,
  ): Promise<DocumentPage<T>> {
    debug("searching documents by field", {
      tenant_id: tenantId,
      collection,
      search_field: searchField,
      limit: limit ?? DEFAULT_PAGE_SIZE,
      cursor: cursor ?? "",
    });
    const request: wire.FindByFieldRequest = {
      tenant_id: tenantId,
      collection,
      field: searchField,
      value_json: encodeJson(value, "search value"),
      page: pageRequest(limit, cursor),
    };
    const response = await this.#unary("failed to search documents", this.#services.documents, this.#services.documents.findByField, request);
    return decodeDocumentPage<T>(response, "search results");
  }

  /**
   * Run a paginated multi-filter query (`QueryDoc`): filters combine with AND, sort levels
   * apply in order. Its `totalCount` is **expensive** — the server filters the complete
   * candidate set to know it — so never call this in a loop just for a count.
   */
  async queryDocuments<T = unknown>(
    tenantId: string,
    collection: string,
    filters: readonly DocumentQueryFilter[],
    sort: readonly DocumentQuerySort[],
    limit?: number,
    cursor?: string,
  ): Promise<DocumentPage<T>> {
    debug("querying documents", {
      tenant_id: tenantId,
      collection,
      filter_count: filters.length,
      sort_count: sort.length,
      limit: limit ?? DEFAULT_PAGE_SIZE,
      cursor: cursor ?? "",
    });
    const request: wire.QueryDocRequest = {
      tenant_id: tenantId,
      collection,
      filters: filters.map((filter) => ({
        field: filter.field,
        operator: QUERY_OPERATORS[filter.operator],
        values_json: filter.values.map((value) => encodeJson(value, "query filter value")),
      })),
      sort: sort.map((level) => ({ field: level.field, direction: SORT_DIRECTIONS[level.direction] })),
      page: pageRequest(limit, cursor),
    };
    const response = await this.#unary("failed to query documents", this.#services.documents, this.#services.documents.queryDoc, request);
    return decodeDocumentPage<T>(response, "queried documents");
  }

  /** List the collections holding at least one document, each with its document count. */
  async listCollections(tenantId: string, limit?: number, cursor?: string): Promise<Page<CollectionInfo>> {
    debug("listing collections", { tenant_id: tenantId, limit: limit ?? DEFAULT_PAGE_SIZE, cursor: cursor ?? "" });
    const request: wire.ListCollectionsRequest = { tenant_id: tenantId, page: pageRequest(limit, cursor) };
    const response = await this.#unary("failed to list collections", this.#services.documents, this.#services.documents.listCollections, request);
    return {
      items: response.collections.map((info) => ({
        collection: info.collection,
        count: parseUint64(info.count, "collection document count"),
      })),
      nextCursor: nonEmpty(response.page?.next_cursor),
    };
  }

  // ---------------------------------------------------------------------------------------
  // Graph
  // ---------------------------------------------------------------------------------------

  /** Fetch one node's properties and decode them. An unknown node is `NOT_FOUND`. */
  async getNode<T = unknown>(tenantId: string, graph: string, nodeId: string): Promise<T> {
    return this.#getNode<T>(tenantId, graph, nodeId, "failed to load node", "node json");
  }

  /**
   * Fetch one edge: its endpoints, label and decoded properties. An unknown edge is
   * `NOT_FOUND`. The result has the same fields {@link addEdge} takes, so it can be
   * written back directly.
   */
  async getEdge<T = unknown>(tenantId: string, graph: string, edgeId: string): Promise<Edge<T>> {
    debug("loading graph edge", { tenant_id: tenantId, graph, edge_id: edgeId });
    const request: wire.GetEdgeRequest = { tenant_id: tenantId, graph, edge_id: edgeId };
    const response = await this.#unary("failed to load edge", this.#services.graph, this.#services.graph.getEdge, request);
    return {
      edgeId,
      from: response.from,
      to: response.to,
      label: response.label,
      value: decodeJson<T>(response.json, "edge json"),
    };
  }

  /** Create or replace one node, by its complete node id. */
  async putNode(tenantId: string, graph: string, nodeId: string, value: unknown, options: WriteOptions = {}): Promise<void> {
    debug("upserting graph node", { tenant_id: tenantId, graph, node_id: nodeId });
    const request = buildPutNodeRequest(tenantId, graph, { nodeId, value, requestId: options.requestId });
    await this.#unary("failed to upsert node", this.#services.graph, this.#services.graph.putNode, request);
  }

  /**
   * Upsert many nodes, at most ten RPCs in flight. Every payload is encoded before
   * anything is sent. Writes to the same `nodeId` keep their order (the last one wins);
   * distinct ids run concurrently. **Not atomic**: the first failure cancels the calls
   * still in flight and is rethrown, and the writes that landed stay.
   */
  async putNodes(tenantId: string, graph: string, nodes: Iterable<NodeInput>): Promise<void> {
    const requests = [...nodes].map((node) => buildPutNodeRequest(tenantId, graph, node));
    debug("upserting graph nodes batch", { tenant_id: tenantId, graph, node_count: requests.length });
    const groups = groupPreservingOrder(requests, (request) => request.node_id);
    await mapConcurrent(groups, CONCURRENT_REQUESTS, async (group, _index, signal) => {
      for (const request of group) {
        await this.#unary("failed to upsert node", this.#services.graph, this.#services.graph.putNode, request, signal);
      }
    });
  }

  /**
   * Create or replace one directed edge. A `(from, label, to)` triplet designates at most
   * one edge: a second edge id on a taken triplet fails with `ALREADY_EXISTS`.
   */
  async addEdge(tenantId: string, graph: string, edge: EdgeInput): Promise<void> {
    const request = buildAddEdgeRequest(tenantId, graph, edge);
    debug("upserting graph edge", {
      tenant_id: tenantId,
      graph,
      edge_id: request.edge_id,
      from: request.from,
      to: request.to,
      label: request.label,
    });
    await this.#unary("failed to add edge", this.#services.graph, this.#services.graph.addEdge, request);
  }

  /**
   * Upsert many edges, at most ten RPCs in flight, with the same ordering and failure
   * rules as {@link putNodes} (grouped by `edgeId`).
   */
  async addEdges(tenantId: string, graph: string, edges: Iterable<EdgeInput>): Promise<void> {
    const requests = [...edges].map((edge) => buildAddEdgeRequest(tenantId, graph, edge));
    debug("upserting graph edges batch", { tenant_id: tenantId, graph, edge_count: requests.length });
    const groups = groupPreservingOrder(requests, (request) => request.edge_id);
    await mapConcurrent(groups, CONCURRENT_REQUESTS, async (group, _index, signal) => {
      for (const request of group) {
        await this.#unary("failed to add edge", this.#services.graph, this.#services.graph.addEdge, request, signal);
      }
    });
  }

  /**
   * Delete one edge. **Idempotent**: deleting an edge that does not exist succeeds; use
   * {@link getEdge} when you need to know whether it was there.
   */
  async deleteEdge(tenantId: string, graph: string, edgeId: string, options: WriteOptions = {}): Promise<void> {
    debug("deleting graph edge", { tenant_id: tenantId, graph, edge_id: edgeId });
    const request: wire.DeleteEdgeRequest = {
      tenant_id: tenantId,
      graph,
      edge_id: edgeId,
      request_id: options.requestId ?? `delete_edge:${randomUUID()}`,
    };
    await this.#unary("failed to delete edge", this.#services.graph, this.#services.graph.deleteEdge, request);
  }

  /** One page of the edges leaving `from` with `label`, as `(nodeId, edgeId)` pairs. */
  async neighborsOut(
    tenantId: string,
    graph: string,
    from: string,
    label: string,
    limit?: number,
    cursor?: string,
  ): Promise<Page<Neighbor>> {
    debug("listing outgoing neighbors", { tenant_id: tenantId, graph, from, label, limit: limit ?? DEFAULT_PAGE_SIZE, cursor: cursor ?? "" });
    const request: wire.NeighborsOutRequest = { tenant_id: tenantId, graph, from, label, page: pageRequest(limit, cursor) };
    const response = await this.#unary("failed to get outgoing neighbors", this.#services.graph, this.#services.graph.neighborsOut, request);
    return neighborPage(response);
  }

  /** One page of the edges arriving at `to` with `label`, as `(nodeId, edgeId)` pairs. */
  async neighborsIn(
    tenantId: string,
    graph: string,
    to: string,
    label: string,
    limit?: number,
    cursor?: string,
  ): Promise<Page<Neighbor>> {
    debug("listing incoming neighbors", { tenant_id: tenantId, graph, to, label, limit: limit ?? DEFAULT_PAGE_SIZE, cursor: cursor ?? "" });
    const request: wire.NeighborsInRequest = { tenant_id: tenantId, graph, to, label, page: pageRequest(limit, cursor) };
    const response = await this.#unary("failed to get incoming neighbors", this.#services.graph, this.#services.graph.neighborsIn, request);
    return neighborPage(response);
  }

  /** List the graphs holding at least one node. */
  async listGraphs(tenantId: string, limit?: number, cursor?: string): Promise<Page<string>> {
    debug("listing graphs", { tenant_id: tenantId, limit: limit ?? DEFAULT_PAGE_SIZE, cursor: cursor ?? "" });
    const request: wire.ListGraphsRequest = { tenant_id: tenantId, page: pageRequest(limit, cursor) };
    const response = await this.#unary("failed to list graphs", this.#services.graph, this.#services.graph.listGraphs, request);
    return { items: response.graphs, nextCursor: nonEmpty(response.page?.next_cursor) };
  }

  /** One page of the node ids stored in `graph`. */
  async listNodes(tenantId: string, graph: string, limit?: number, cursor?: string): Promise<Page<string>> {
    debug("listing graph nodes", { tenant_id: tenantId, graph, limit: limit ?? DEFAULT_PAGE_SIZE, cursor: cursor ?? "" });
    const request: wire.ListNodesRequest = { tenant_id: tenantId, graph, page: pageRequest(limit, cursor) };
    const response = await this.#unary("failed to list nodes", this.#services.graph, this.#services.graph.listNodes, request);
    return { items: response.node_ids, nextCursor: nonEmpty(response.page?.next_cursor) };
  }

  /**
   * One {@link neighborsOut} page, with the node payload of each neighbor on that page
   * fetched concurrently (at most ten in flight, order preserved). The work is bounded by
   * `limit`, not by the node's degree; the cursor is the one `neighborsOut` issued.
   */
  async neighborNodesOut<T = unknown>(
    tenantId: string,
    graph: string,
    nodeId: string,
    label: string,
    limit?: number,
    cursor?: string,
  ): Promise<Page<NeighborNode<T>>> {
    const page = await this.neighborsOut(tenantId, graph, nodeId, label, limit, cursor);
    return { items: await this.#fetchNeighborNodes<T>(tenantId, graph, page.items), nextCursor: page.nextCursor };
  }

  /** The incoming counterpart of {@link neighborNodesOut}. */
  async neighborNodesIn<T = unknown>(
    tenantId: string,
    graph: string,
    nodeId: string,
    label: string,
    limit?: number,
    cursor?: string,
  ): Promise<Page<NeighborNode<T>>> {
    const page = await this.neighborsIn(tenantId, graph, nodeId, label, limit, cursor);
    return { items: await this.#fetchNeighborNodes<T>(tenantId, graph, page.items), nextCursor: page.nextCursor };
  }

  /**
   * Walk **every** outgoing-neighbor page, then fetch every neighbor's payload. Unbounded:
   * the cost is the node's whole degree. Prefer {@link neighborNodesOut} for a node whose
   * degree you do not control.
   */
  async getOutgoingNeighborNodes<T = unknown>(tenantId: string, graph: string, nodeId: string, label: string): Promise<NeighborNode<T>[]> {
    return this.#getNeighborNodes<T>("out", tenantId, graph, nodeId, label);
  }

  /** The incoming counterpart of {@link getOutgoingNeighborNodes}. Unbounded likewise. */
  async getIncomingNeighborNodes<T = unknown>(tenantId: string, graph: string, nodeId: string, label: string): Promise<NeighborNode<T>[]> {
    return this.#getNeighborNodes<T>("in", tenantId, graph, nodeId, label);
  }

  // ---------------------------------------------------------------------------------------
  // Files
  // ---------------------------------------------------------------------------------------

  /**
   * Upload an in-memory file, chunked at 1 MiB. The SHA-256 digest is computed unless
   * `options.checksum` supplies it (exactly 32 bytes). A file over `maxFileBytes` fails
   * with `kind: "validation"` before anything is sent.
   *
   * On `UNAUTHENTICATED` the token is refreshed and the upload replayed once, under the
   * **same** `requestId`, so a replay landing on an upload the server already committed
   * is absorbed rather than written twice. Replacing an existing `fileId` is atomic: a
   * concurrent download serves the old version or the new one, never a mix.
   */
  async uploadFile(
    tenantId: string,
    bucket: string,
    fileId: string,
    bytes: Uint8Array,
    options: FileUploadOptions = {},
  ): Promise<void> {
    validateFileSize(BigInt(bytes.byteLength), this.#maxFileBytes);
    debug("uploading file", { tenant_id: tenantId, bucket, file_id: fileId, size_bytes: bytes.byteLength });
    const checksum = await resolveChecksum(bytes, options.checksum);
    const metadata = uploadMetadata(
      tenantId,
      bucket,
      fileId,
      checksum,
      options.requestId ?? `upload_file:${randomUUID()}`,
      options.contentType,
      options.timestamps,
    );
    try {
      await this.#uploadRaw(chunkUploadRequests(metadata, bytes));
    } catch (error) {
      if (!(await this.#refreshForReplay(UPLOAD_OPERATION, error))) throw error;
      await this.#uploadRaw(chunkUploadRequests(metadata, bytes));
    }
  }

  /**
   * Upload a file from a source of arbitrarily-sized pieces without buffering it whole —
   * the **assisted** streaming tier: pieces are re-chunked to the 1 MiB wire contract and
   * the total is checked against `options.sizeBytes`; the caller supplies the 32-byte
   * SHA-256 `options.checksum`, since it travels before any piece is read.
   *
   * A source with more bytes than declared, or fewer, fails with `kind: "validation"`; a
   * source that throws fails with `kind: "io"` (context `"the upload chunk stream"`), and
   * either way the call is cancelled, so nothing is published. A source that throws after
   * every declared byte was read is forgiven (with a warning) and the upload completes.
   *
   * Refreshes the token first when it is nearly expired, but is **not** replayed on
   * `UNAUTHENTICATED` — the source is yours and cannot be re-read for you. Recover with
   * {@link refreshAuthToken} and a fresh source.
   */
  async uploadFileChunked(
    tenantId: string,
    bucket: string,
    fileId: string,
    chunks: AsyncIterable<Uint8Array> | Iterable<Uint8Array>,
    options: FileStreamUploadOptions,
  ): Promise<void> {
    validateFileSize(options.sizeBytes, this.#maxFileBytes);
    const checksum = requireChecksum(options.checksum);
    debug("uploading file from a chunk stream", {
      tenant_id: tenantId,
      bucket,
      file_id: fileId,
      size_bytes: options.sizeBytes.toString(),
    });
    const metadata = uploadMetadata(
      tenantId,
      bucket,
      fileId,
      checksum,
      options.requestId ?? `upload_file:${randomUUID()}`,
      options.contentType,
      options.timestamps,
    );
    await this.#uploadRaw(rechunkUploadRequests(metadata, options.sizeBytes, chunks));
  }

  /**
   * Upload a caller-built message stream — the **raw** escape hatch, with no
   * re-chunking, no validation and no generated `requestId`: every {@link UploadRequest}
   * goes on the wire as given. The caller owns the whole contract (metadata and a 32-byte
   * checksum on the first message, at most 1 MiB per `chunk`, `sizeBytes` equal to the
   * sum). Like {@link uploadFileChunked}, it refreshes first but is never replayed.
   */
  async uploadFileStream(requests: AsyncIterable<UploadRequest> | Iterable<UploadRequest>): Promise<void> {
    debug("uploading a caller-built file stream");
    await this.#uploadRaw(toWireUploadRequests(requests));
  }

  /**
   * Open a download and return its chunks as an async iterator. The call opening the
   * stream is refreshed and replayed once on `UNAUTHENTICATED`, before any chunk is
   * handed over; a failure later in the transfer is a `kind: "status"` error from the
   * iterator. Stop early with `break` (or `return()`) to cancel the call; an iterator you
   * abandon without either keeps the call open.
   *
   * Nothing checks the bytes against the stored checksum — see
   * {@link downloadFileVerified}.
   */
  async downloadFileStream(tenantId: string, bucket: string, fileId: string): Promise<AsyncIterableIterator<Uint8Array>> {
    debug("downloading file", { tenant_id: tenantId, bucket, file_id: fileId });
    await this.#refreshTokenBeforeStream(DOWNLOAD_OPERATION);
    const request: wire.DownloadRequest = { tenant_id: tenantId, bucket, file_id: fileId };
    const open = async (): Promise<DownloadIterator> => {
      const call = this.#services.files.download(request, this.#metadata());
      const iterator = call[Symbol.asyncIterator]() as AsyncIterator<wire.DownloadResponse>;
      let first: IteratorResult<wire.DownloadResponse>;
      try {
        first = await iterator.next();
      } catch (cause) {
        call.cancel();
        throw rpcError(DOWNLOAD_OPERATION, cause);
      }
      return new DownloadIterator(call, iterator, first);
    };
    try {
      return await open();
    } catch (error) {
      if (!(await this.#refreshForReplay(DOWNLOAD_OPERATION, error))) throw error;
      return open();
    }
  }

  /**
   * Download a whole file into memory. **Nothing bounds what it allocates** — use
   * {@link downloadFileVerified} (bounded by the stored size), {@link downloadFileStream}
   * or {@link downloadFileVerifiedTo} for a file whose size you do not control.
   */
  async downloadFile(tenantId: string, bucket: string, fileId: string): Promise<Uint8Array> {
    const chunks: Buffer[] = [];
    for await (const chunk of await this.downloadFileStream(tenantId, bucket, fileId)) {
      chunks.push(Buffer.from(chunk));
    }
    return Buffer.concat(chunks);
  }

  /**
   * Download a whole file into memory and verify it: {@link statFile} first, then the
   * byte count against `sizeBytes` (`kind: "sizeMismatch"`, raised the moment it
   * overshoots) and the SHA-256 against `checksum` (`kind: "checksumMismatch"`).
   *
   * **What it proves**: the bytes received are the bytes the uploader *declared*. The
   * server never checked the uploader's checksum against the payload, so this catches
   * storage corruption, truncation and partial overwrites, not an uploader whose declared
   * digest never matched its own bytes.
   */
  async downloadFileVerified(tenantId: string, bucket: string, fileId: string): Promise<Uint8Array> {
    const metadata = await this.statFile(tenantId, bucket, fileId);
    debug("downloading file with verification", {
      tenant_id: tenantId,
      bucket,
      file_id: fileId,
      size_bytes: metadata.sizeBytes.toString(),
    });
    const chunks: Buffer[] = [];
    const sink: ChunkSink = {
      async write(chunk) {
        chunks.push(Buffer.from(chunk));
      },
      async flush() {},
      release() {},
    };
    await this.#downloadVerifiedInto(tenantId, bucket, fileId, metadata, sink);
    return Buffer.concat(chunks);
  }

  /**
   * The verification of {@link downloadFileVerified} with **no buffer at all**: each chunk
   * is hashed and written to `writer` as it arrives, waiting for the writer to accept it.
   * Resolves to the number of bytes written. The writer is neither ended nor closed.
   *
   * **A failed verification has already written bytes** — a digest is only known at the
   * last byte — so write to a temporary name and rename on success. A writer that refuses
   * a chunk fails with `kind: "io"` and context `"writing the downloaded file"`.
   */
  async downloadFileVerifiedTo(tenantId: string, bucket: string, fileId: string, writer: DownloadWriter): Promise<bigint> {
    const metadata = await this.statFile(tenantId, bucket, fileId);
    debug("downloading file with verification into a caller-supplied writer", {
      tenant_id: tenantId,
      bucket,
      file_id: fileId,
      size_bytes: metadata.sizeBytes.toString(),
    });
    return this.#downloadVerifiedInto(tenantId, bucket, fileId, metadata, chunkSinkFor(writer));
  }

  /**
   * Fetch a file's size, content type, declared checksum and dates. The dates are
   * {@link FileTimestamp}s: the raw string, parsed only when asked, so a server writing
   * another format never fails this call.
   */
  async statFile(tenantId: string, bucket: string, fileId: string): Promise<FileMetadata> {
    debug("reading file metadata", { tenant_id: tenantId, bucket, file_id: fileId });
    const request: wire.StatRequest = { tenant_id: tenantId, bucket, file_id: fileId };
    const response = await this.#unary("failed to stat file", this.#services.files, this.#services.files.stat, request);
    return {
      sizeBytes: parseUint64(response.size_bytes, "file size"),
      contentType: response.content_type,
      checksum: Uint8Array.from(response.checksum),
      createdAt: new FileTimestamp(response.created_at),
      updatedAt: new FileTimestamp(response.updated_at),
    };
  }

  /** List the buckets holding at least one file. */
  async listBuckets(tenantId: string, limit?: number, cursor?: string): Promise<Page<string>> {
    debug("listing buckets", { tenant_id: tenantId, limit: limit ?? DEFAULT_PAGE_SIZE, cursor: cursor ?? "" });
    const request: wire.ListBucketsRequest = { tenant_id: tenantId, page: pageRequest(limit, cursor) };
    const response = await this.#unary("failed to list buckets", this.#services.files, this.#services.files.listBuckets, request);
    return { items: response.buckets, nextCursor: nonEmpty(response.page?.next_cursor) };
  }

  /** One page of the file ids stored in `bucket`. */
  async listFiles(tenantId: string, bucket: string, limit?: number, cursor?: string): Promise<Page<string>> {
    debug("listing files", { tenant_id: tenantId, bucket, limit: limit ?? DEFAULT_PAGE_SIZE, cursor: cursor ?? "" });
    const request: wire.ListFilesRequest = { tenant_id: tenantId, bucket, page: pageRequest(limit, cursor) };
    const response = await this.#unary("failed to list files", this.#services.files, this.#services.files.listFiles, request);
    return { items: response.file_ids, nextCursor: nonEmpty(response.page?.next_cursor) };
  }

  /**
   * Delete one file. **Idempotent**: deleting a file that does not exist succeeds. Only
   * the published version is removed; an upload in progress is never erased.
   */
  async deleteFile(tenantId: string, bucket: string, fileId: string, options: WriteOptions = {}): Promise<void> {
    debug("deleting file", { tenant_id: tenantId, bucket, file_id: fileId });
    const request: wire.DeleteRequest = {
      tenant_id: tenantId,
      bucket,
      file_id: fileId,
      request_id: options.requestId ?? `delete_file:${randomUUID()}`,
    };
    await this.#unary("failed to delete file", this.#services.files, this.#services.files.delete, request);
  }

  // ---------------------------------------------------------------------------------------
  // Tenants
  // ---------------------------------------------------------------------------------------

  /**
   * List the tenant ids known to the deployment. Not scoped to a tenant, and not
   * access-controlled: any authenticated data-plane token can call it.
   */
  async listTenants(limit?: number, cursor?: string): Promise<Page<string>> {
    debug("listing tenants", { limit: limit ?? DEFAULT_PAGE_SIZE, cursor: cursor ?? "" });
    const request: wire.ListTenantsRequest = { page: pageRequest(limit, cursor) };
    const response = await this.#unary("failed to list tenants", this.#services.tenants, this.#services.tenants.listTenants, request);
    return { items: response.tenant_ids, nextCursor: nonEmpty(response.page?.next_cursor) };
  }

  // ---------------------------------------------------------------------------------------
  // Internals
  // ---------------------------------------------------------------------------------------

  #metadata(): grpc.Metadata {
    return this.#tokenManager?.metadata() ?? new grpc.Metadata();
  }

  /**
   * Issue one unary RPC: apply the per-attempt deadline, and on `UNAUTHENTICATED` refresh
   * the token and retry exactly once. Every unary call goes through here.
   */
  async #unary<Request, Response>(
    operation: string,
    client: grpc.Client,
    method: wire.UnaryMethod<Request, Response>,
    request: Request,
    signal?: AbortSignal,
  ): Promise<Response> {
    const attempt = (): Promise<Response> => {
      const options: grpc.CallOptions =
        this.#requestTimeoutMs === undefined ? {} : { deadline: Date.now() + this.#requestTimeoutMs };
      return unaryCall(operation, method.bind(client), request, this.#metadata(), options, signal);
    };
    try {
      return await attempt();
    } catch (error) {
      if (!(await this.#refreshForReplay(operation, error))) throw error;
      return attempt();
    }
  }

  /**
   * Whether `error` is an `UNAUTHENTICATED` to replay once, refreshing the token if so.
   * `false` when auth is disabled, and when the refresh itself fails (with a warning: the
   * original error the caller then sees says nothing about why).
   */
  async #refreshForReplay(operation: string, error: unknown): Promise<boolean> {
    if (!(error instanceof RociaDbError) || !error.isUnauthenticated() || !this.#tokenManager) return false;
    debug("upstream rejected the call as unauthenticated; refreshing the token and retrying once", { operation });
    try {
      await this.#tokenManager.refreshNow();
      return true;
    } catch (refreshError) {
      warn("refreshing the auth token after an UNAUTHENTICATED response failed; returning the original error", {
        operation,
        error: refreshError,
      });
      return false;
    }
  }

  /** Refresh before a streaming call when little of the token's lifetime is left; never fails. */
  async #refreshTokenBeforeStream(operation: string): Promise<void> {
    if (!this.#tokenManager) return;
    try {
      await this.#tokenManager.ensureFresh(STREAMING_TOKEN_REFRESH_MARGIN_MS);
    } catch (error) {
      warn("refreshing the auth token before a streaming RPC failed; continuing with the cached token", {
        operation,
        error,
      });
    }
  }

  /**
   * Drive one `Upload` call over `requests`, respecting backpressure. An error thrown by
   * `requests` itself (a validation or I/O failure of the SDK's re-chunker, or a caller's
   * raw stream that threw) cancels the call and takes precedence over the status the
   * server then reports.
   */
  async #uploadRaw(requests: AsyncIterable<wire.UploadRequest> | Iterable<wire.UploadRequest>): Promise<void> {
    await this.#refreshTokenBeforeStream(UPLOAD_OPERATION);
    let clientError: unknown;
    let settled = false;
    let resolveEnded!: () => void;
    let rejectEnded!: (error: unknown) => void;
    const ended = new Promise<void>((resolve, reject) => {
      resolveEnded = () => {
        if (!settled) {
          settled = true;
          resolve();
        }
      };
      rejectEnded = (error) => {
        if (!settled) {
          settled = true;
          reject(error);
        }
      };
    });
    const endedQuietly = ended.then(
      () => undefined,
      () => undefined,
    );
    const call = this.#services.files.upload(this.#metadata(), {}, (error) =>
      error ? rejectEnded(rpcError(UPLOAD_OPERATION, error)) : resolveEnded(),
    );
    // A stream with no 'error' listener crashes the process; the callback above reports it.
    call.on("error", (error) => rejectEnded(rpcError(UPLOAD_OPERATION, error)));

    void (async () => {
      try {
        for await (const request of requests) {
          if (settled) return;
          if (!call.write(request)) {
            const drained = new AbortController();
            await Promise.race([once(call, "drain", { signal: drained.signal }).catch(() => undefined), endedQuietly]);
            drained.abort();
          }
          if (settled) return;
        }
        call.end();
      } catch (cause) {
        clientError = cause instanceof RociaDbError ? cause : ioError("the upload request stream", cause);
        call.cancel();
        // Settle even if grpc-js never reports the cancellation.
        rejectEnded(clientError);
      }
    })();

    try {
      await ended;
    } catch (error) {
      throw clientError ?? error;
    }
    if (clientError !== undefined) throw clientError;
  }

  async #downloadVerifiedInto(
    tenantId: string,
    bucket: string,
    fileId: string,
    metadata: FileMetadata,
    sink: ChunkSink,
  ): Promise<bigint> {
    const verified = new VerifiedDownload(metadata.sizeBytes);
    const chunks = await this.downloadFileStream(tenantId, bucket, fileId);
    try {
      for await (const chunk of chunks) {
        verified.record(chunk);
        await sink.write(chunk);
      }
      const written = verified.finish(metadata.checksum);
      await sink.flush();
      return written;
    } finally {
      await chunks.return?.();
      sink.release();
    }
  }

  async #getNode<T>(tenantId: string, graph: string, nodeId: string, operation: string, context: string, signal?: AbortSignal): Promise<T> {
    debug("loading graph node", { tenant_id: tenantId, graph, node_id: nodeId });
    const request: wire.GetNodeRequest = { tenant_id: tenantId, graph, node_id: nodeId };
    const response = await this.#unary(operation, this.#services.graph, this.#services.graph.getNode, request, signal);
    return decodeJson<T>(response.json, context);
  }

  async #fetchNeighborNodes<T>(tenantId: string, graph: string, neighbors: readonly Neighbor[]): Promise<NeighborNode<T>[]> {
    debug("loading neighbor nodes", { tenant_id: tenantId, graph, neighbor_count: neighbors.length });
    return mapConcurrent(neighbors, CONCURRENT_REQUESTS, async (neighbor, _index, signal) => ({
      edgeId: neighbor.edgeId,
      nodeId: neighbor.nodeId,
      value: await this.#getNode<T>(tenantId, graph, neighbor.nodeId, "failed to get neighbor node", "neighbor node json", signal),
    }));
  }

  async #getNeighborNodes<T>(
    direction: "out" | "in",
    tenantId: string,
    graph: string,
    nodeId: string,
    label: string,
  ): Promise<NeighborNode<T>[]> {
    const neighbors: Neighbor[] = [];
    const seenCursors = new Set<string>();
    let cursor: string | undefined;
    for (;;) {
      if (cursor !== undefined) seenCursors.add(cursor);
      const page =
        direction === "out"
          ? await this.neighborsOut(tenantId, graph, nodeId, label, NEIGHBOR_PAGE_SIZE, cursor)
          : await this.neighborsIn(tenantId, graph, nodeId, label, NEIGHBOR_PAGE_SIZE, cursor);
      neighbors.push(...page.items);
      cursor = nextPaginationCursor(seenCursors, page.nextCursor);
      if (cursor === undefined) break;
    }
    debug("walked every neighbor page", { tenant_id: tenantId, graph, node_id: nodeId, label, neighbor_count: neighbors.length });
    return this.#fetchNeighborNodes<T>(tenantId, graph, neighbors);
  }
}

/**
 * The async iterator {@link RociaDbClient.downloadFileStream} returns: the first message
 * (already received, so the open could be replayed), then the rest of the stream.
 * `return()` cancels the call whether or not iteration had started.
 */
class DownloadIterator implements AsyncIterableIterator<Uint8Array> {
  readonly #call: grpc.ClientReadableStream<wire.DownloadResponse>;
  readonly #iterator: AsyncIterator<wire.DownloadResponse>;
  #first?: IteratorResult<wire.DownloadResponse>;
  #done = false;

  constructor(
    call: grpc.ClientReadableStream<wire.DownloadResponse>,
    iterator: AsyncIterator<wire.DownloadResponse>,
    first: IteratorResult<wire.DownloadResponse>,
  ) {
    this.#call = call;
    this.#iterator = iterator;
    this.#first = first;
  }

  [Symbol.asyncIterator](): this {
    return this;
  }

  async next(): Promise<IteratorResult<Uint8Array>> {
    if (this.#done) return { done: true, value: undefined };
    let result: IteratorResult<wire.DownloadResponse>;
    if (this.#first) {
      result = this.#first;
      this.#first = undefined;
    } else {
      try {
        result = await this.#iterator.next();
      } catch (cause) {
        this.#finish();
        throw rpcError(DOWNLOAD_STREAM_OPERATION, cause);
      }
    }
    if (result.done) {
      this.#finish();
      return { done: true, value: undefined };
    }
    return { done: false, value: result.value.chunk };
  }

  async return(): Promise<IteratorResult<Uint8Array>> {
    this.#finish();
    return { done: true, value: undefined };
  }

  #finish(): void {
    if (this.#done) return;
    this.#done = true;
    this.#first = undefined;
    this.#call.cancel();
  }
}

/**
 * Call a unary gRPC method and settle with its result. `signal` cancels the in-flight
 * call when it aborts (the batch helpers use it to cancel a failed batch's other calls).
 */
export function unaryCall<Request, Response>(
  operation: string,
  method: (
    request: Request,
    metadata: grpc.Metadata,
    options: grpc.CallOptions,
    callback: (error: grpc.ServiceError | null, response?: Response) => void,
  ) => grpc.ClientUnaryCall,
  request: Request,
  metadata: grpc.Metadata,
  options: grpc.CallOptions = {},
  signal?: AbortSignal,
): Promise<Response> {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) {
      reject(new RociaDbError(`${operation}: aborted`, { kind: "status", operation, code: grpc.status.CANCELLED }));
      return;
    }
    let call: grpc.ClientUnaryCall | undefined;
    const onAbort = (): void => call?.cancel();
    signal?.addEventListener("abort", onAbort, { once: true });
    call = method(request, metadata, options, (error, response) => {
      signal?.removeEventListener("abort", onAbort);
      if (error) reject(rpcError(operation, error));
      else if (response === undefined) {
        reject(new RociaDbError(`${operation}: the server returned no response`, { kind: "status", operation }));
      } else resolve(response);
    });
  });
}

/**
 * Validate a host URL: a scheme (`http` or `https`, default `http`), a hostname and an
 * optional port, nothing else. Exported for unit testing.
 */
export function endpointFromHost(host: string): { address: string; tls: boolean } {
  if (host.includes("#")) {
    throw configError(`RociaDB host must contain only a hostname and port, got a fragment in ${JSON.stringify(host)}`);
  }
  let url: URL;
  try {
    url = new URL(host.includes("://") ? host : `http://${host}`);
  } catch (cause) {
    throw configError("invalid upstream host", cause);
  }
  if (url.protocol !== "http:" && url.protocol !== "https:") {
    throw configError(`RociaDB host must use http:// or https://, got ${JSON.stringify(url.protocol)}`);
  }
  if (url.pathname !== "/" && url.pathname !== "") {
    throw configError(`RociaDB host must contain only a hostname and port, got path ${JSON.stringify(url.pathname)}`);
  }
  if (url.search !== "" || host.includes("?")) {
    throw configError(`RociaDB host must contain only a hostname and port, got query ${JSON.stringify(url.search)}`);
  }
  if (!url.hostname || url.username || url.password) {
    throw configError("RociaDB host must contain only a hostname and port");
  }
  // WHATWG URL drops a port equal to the scheme's default (`https://h:443` has port ""),
  // so the default is filled back in from the scheme.
  const tls = url.protocol === "https:";
  const port = url.port || (tls ? "443" : "80");
  return { address: `${url.hostname}:${port}`, tls };
}

function resolveTimeout(value: number, name: string): number {
  if (!Number.isFinite(value) || value <= 0) throw configError(`${name} must be greater than zero`);
  return value;
}

function waitForReady(client: grpc.Client, timeoutMs: number): Promise<void> {
  return new Promise((resolve, reject) => {
    client.waitForReady(Date.now() + timeoutMs, (error) => (error ? reject(error) : resolve()));
  });
}

function buildPutNodeRequest(tenantId: string, graph: string, node: NodeInput): wire.PutNodeRequest {
  return {
    tenant_id: tenantId,
    graph,
    node_id: node.nodeId,
    json: encodeJson(node.value, "node json"),
    request_id: node.requestId ?? `put_node:${randomUUID()}`,
  };
}

function buildAddEdgeRequest(tenantId: string, graph: string, edge: EdgeInput): wire.AddEdgeRequest {
  return {
    tenant_id: tenantId,
    graph,
    edge_id: edge.edgeId,
    from: edge.from,
    to: edge.to,
    label: edge.label,
    json: encodeJson(edge.value, "edge json"),
    request_id: edge.requestId ?? `add_edge:${randomUUID()}`,
  };
}

function neighborPage(response: wire.NeighborsResponse): Page<Neighbor> {
  return {
    items: response.neighbors.map((neighbor) => ({ nodeId: neighbor.node_id, edgeId: neighbor.edge_id })),
    nextCursor: nonEmpty(response.page?.next_cursor),
  };
}

/**
 * The cursor to follow next, or `undefined` to stop: the server's cursor unless it is
 * absent or one already followed (a cycle, however many steps long). An empty or short
 * page never stops the walk on its own. Exported for unit testing.
 */
export function nextPaginationCursor(seenCursors: ReadonlySet<string>, nextCursor: string | undefined): string | undefined {
  return nextCursor !== undefined && !seenCursors.has(nextCursor) ? nextCursor : undefined;
}

/**
 * Decode one document page: every item's JSON (an error names the item's index), the
 * cursor, the total, and the ids, which must pair one-to-one with the items or be empty.
 * Exported for unit testing.
 */
export function decodeDocumentPage<T>(response: wire.DocumentListResponse, context: string): DocumentPage<T> {
  const ids = response.ids ?? [];
  if (ids.length !== 0 && ids.length !== response.json.length) {
    throw decodeError(context, `the server returned ${ids.length} ids for ${response.json.length} documents`);
  }
  const items = response.json.map((json, index) => {
    try {
      return JSON.parse(Buffer.from(json).toString("utf8")) as T;
    } catch (cause) {
      throw decodeError(context, `item ${index}: ${cause instanceof Error ? cause.message : String(cause)}`, cause);
    }
  });
  const totalCount = parseUint64(response.total_count, "document total count");
  return { items, nextCursor: nonEmpty(response.page?.next_cursor), totalCount, ids: [...ids] };
}
