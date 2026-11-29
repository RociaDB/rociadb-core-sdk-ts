/**
 * An in-process RociaDB server for the integration tests: all four services over a fake
 * in-memory store, bound to 127.0.0.1 on an ephemeral port.
 *
 * It reproduces the parts of the wire contract the SDK depends on — cursor pagination,
 * `total_count`, document ids, the `(from, label, to)` edge uniqueness rule, idempotent
 * deletes, `request_id` deduplication, the 1 MiB upload chunk cap, a checksum length
 * check that never looks at the bytes, atomic file replacement, and the `reason` trailing
 * metadata on every error — and offers scripted per-RPC failures, per-RPC delays, and a
 * recorder of every call with the `authorization` header it carried.
 *
 * It proves things about the client, never about the real server.
 */
import * as grpc from "@grpc/grpc-js";
import { loadRociaPackage } from "../../proto.js";
import type * as wire from "../../proto.js";

const MAX_CHUNK = 1_048_576;
const SERVER_DEFAULT_PAGE = 50;

export interface RecordedCall {
  rpc: string;
  authorization?: string;
  request?: unknown;
}

interface StoredFile {
  data: Buffer;
  contentType: string;
  checksum: Buffer;
  createdAt: string;
  updatedAt: string;
}

interface StoredEdge {
  from: string;
  to: string;
  label: string;
  json: Buffer;
}

interface ScriptedFailure {
  code: grpc.status;
  reason: string;
  remaining: number;
}

const REASONS: Partial<Record<grpc.status, string>> = {
  [grpc.status.INVALID_ARGUMENT]: "invalid_argument",
  [grpc.status.NOT_FOUND]: "not_found",
  [grpc.status.ALREADY_EXISTS]: "already_exists",
  [grpc.status.PERMISSION_DENIED]: "permission_denied",
  [grpc.status.UNAUTHENTICATED]: "unauthenticated",
  [grpc.status.INTERNAL]: "internal",
  [grpc.status.ABORTED]: "aborted",
  [grpc.status.UNAVAILABLE]: "storage_unavailable",
};

export class RpcFailure extends Error {
  constructor(
    readonly code: grpc.status,
    message: string,
    readonly reason = REASONS[code] ?? "internal",
  ) {
    super(message);
  }
}

function serviceError(failure: RpcFailure): Partial<grpc.ServiceError> {
  const metadata = new grpc.Metadata();
  metadata.set("reason", failure.reason);
  return { code: failure.code, details: failure.message, metadata };
}

function pageOf<T>(items: readonly T[], keyOf: (item: T) => string, page: wire.PageRequest | undefined): { items: T[]; next: string } {
  const limit = page?.limit ?? SERVER_DEFAULT_PAGE;
  if (limit === 0) throw new RpcFailure(grpc.status.INVALID_ARGUMENT, "limit must be greater than zero");
  const cursor = page?.cursor ? Buffer.from(page.cursor, "base64url").toString("utf8") : undefined;
  const sorted = [...items].sort((a, b) => (keyOf(a) < keyOf(b) ? -1 : keyOf(a) > keyOf(b) ? 1 : 0));
  const start = cursor === undefined ? 0 : sorted.findIndex((item) => keyOf(item) > cursor);
  const from = start === -1 ? sorted.length : start;
  const slice = sorted.slice(from, from + limit);
  const more = from + limit < sorted.length;
  return { items: slice, next: more && slice.length > 0 ? Buffer.from(keyOf(slice.at(-1)!)).toString("base64url") : "" };
}

export class FakeRociaDb {
  readonly calls: RecordedCall[] = [];
  /** The first message of every upload stream that ended (chunk emptied). */
  readonly uploadFirstMessages: wire.UploadRequest[] = [];
  /** The chunk sizes of every upload stream that ended. */
  readonly uploadMessageSizes: number[][] = [];
  /** Tokens the server accepts; empty means any token (or none) is accepted. */
  readonly acceptedTokens = new Set<string>();
  /** Download chunk size the server slices files into. */
  downloadChunkBytes = 64 * 1024;
  /** When set, the file bytes served by Download are altered by this function. */
  corruptDownload?: (data: Buffer) => Buffer;
  /** Whether ids are sent on document listings (a pre-1.0.0 server sends none). */
  sendIds = true;
  readonly documents = new Map<string, Map<string, Buffer>>();
  readonly nodes = new Map<string, Buffer>();
  readonly edges = new Map<string, StoredEdge>();
  readonly files = new Map<string, StoredFile>();
  readonly #dedup = new Set<string>();
  readonly #failures = new Map<string, ScriptedFailure[]>();
  readonly #delays = new Map<string, number>();
  #server?: grpc.Server;
  address = "";

  /** Fail the next `count` calls of `rpc` with `code`. */
  failNext(rpc: string, code: grpc.status, count = 1, reason?: string): void {
    const queue = this.#failures.get(rpc) ?? [];
    queue.push({ code, reason: reason ?? REASONS[code] ?? "internal", remaining: count });
    this.#failures.set(rpc, queue);
  }

  /** Drop every scripted failure still queued for `rpc`. */
  clearFailures(rpc: string): void {
    this.#failures.delete(rpc);
  }

  /** Delay every call of `rpc` by `ms` before answering. */
  delay(rpc: string, ms: number): void {
    this.#delays.set(rpc, ms);
  }

  callsOf(rpc: string): RecordedCall[] {
    return this.calls.filter((call) => call.rpc === rpc);
  }

  async start(): Promise<string> {
    const services = loadRociaPackage().rocia.v1;
    const server = new grpc.Server();
    server.addService(services.DocumentService.service, this.#documentService());
    server.addService(services.GraphService.service, this.#graphService());
    server.addService(services.FileService.service, this.#fileService());
    server.addService(services.TenantService.service, this.#tenantService());
    const port = await new Promise<number>((resolve, reject) =>
      server.bindAsync("127.0.0.1:0", grpc.ServerCredentials.createInsecure(), (error, bound) =>
        error ? reject(error) : resolve(bound),
      ),
    );
    this.#server = server;
    this.address = `http://127.0.0.1:${port}`;
    return this.address;
  }

  async stop(): Promise<void> {
    const server = this.#server;
    if (!server) return;
    await new Promise<void>((resolve) => server.tryShutdown(() => resolve()));
    server.forceShutdown();
  }

  /** Record the call, enforce auth and scripted failures, apply delays. */
  async #enter(rpc: string, metadata: grpc.Metadata, request?: unknown): Promise<void> {
    const authorization = metadata.get("authorization")[0]?.toString();
    this.calls.push({ rpc, authorization, request });
    const delay = this.#delays.get(rpc);
    if (delay) await new Promise((resolve) => setTimeout(resolve, delay));
    const queue = this.#failures.get(rpc);
    const scripted = queue?.[0];
    if (scripted) {
      scripted.remaining -= 1;
      if (scripted.remaining <= 0) queue!.shift();
      throw new RpcFailure(scripted.code, `scripted ${grpc.status[scripted.code]}`, scripted.reason);
    }
    if (this.acceptedTokens.size > 0) {
      const token = authorization?.replace(/^Bearer /, "");
      if (!token || !this.acceptedTokens.has(token)) {
        throw new RpcFailure(grpc.status.UNAUTHENTICATED, "token rejected");
      }
    }
  }

  #unary<Request, Response>(rpc: string, handler: (request: Request) => Response) {
    return (call: grpc.ServerUnaryCall<Request, Response>, callback: grpc.sendUnaryData<Response>): void => {
      this.#enter(rpc, call.metadata, call.request)
        .then(() => callback(null, handler(call.request)))
        .catch((error: unknown) => {
          const failure = error instanceof RpcFailure ? error : new RpcFailure(grpc.status.INTERNAL, String(error));
          callback(serviceError(failure) as grpc.ServiceError);
        });
    };
  }

  /** Absorb a replayed write: true when `(operation, target, requestId)` was seen before. */
  #seen(operation: string, tenant: string, target: string, requestId: string): boolean {
    if (!requestId) return false;
    const key = `${operation}\u0000${tenant}\u0000${target}\u0000${requestId}`;
    if (this.#dedup.has(key)) return true;
    this.#dedup.add(key);
    return false;
  }

  #collection(tenant: string, collection: string): Map<string, Buffer> {
    const key = `${tenant}\u0000${collection}`;
    let documents = this.documents.get(key);
    if (!documents) {
      documents = new Map();
      this.documents.set(key, documents);
    }
    return documents;
  }

  #documentPage(entries: [string, Buffer][], page: wire.PageRequest | undefined): wire.DocumentListResponse {
    const result = pageOf(entries, ([id]) => id, page);
    return {
      json: result.items.map(([, json]) => json),
      ids: this.sendIds ? result.items.map(([id]) => id) : [],
      total_count: String(entries.length),
      page: { next_cursor: result.next },
    };
  }

  #documentService(): grpc.UntypedServiceImplementation {
    return {
      PutDoc: this.#unary("PutDoc", (request: wire.PutDocRequest) => {
        if (!this.#seen("PutDoc", request.tenant_id, `${request.collection}/${request.id}`, request.request_id)) {
          JSON.parse(request.json.toString());
          this.#collection(request.tenant_id, request.collection).set(request.id, Buffer.from(request.json));
        }
        return {};
      }),
      GetDoc: this.#unary("GetDoc", (request: wire.GetDocRequest) => {
        const json = this.#collection(request.tenant_id, request.collection).get(request.id);
        if (!json) throw new RpcFailure(grpc.status.NOT_FOUND, "document not found");
        return { json };
      }),
      DeleteDoc: this.#unary("DeleteDoc", (request: wire.DeleteDocRequest) => {
        this.#collection(request.tenant_id, request.collection).delete(request.id);
        return {};
      }),
      ListDoc: this.#unary("ListDoc", (request: wire.ListDocRequest) =>
        this.#documentPage([...this.#collection(request.tenant_id, request.collection)], request.page),
      ),
      FindByField: this.#unary("FindByField", (request: wire.FindByFieldRequest) => {
        const wanted = JSON.stringify(JSON.parse(request.value_json.toString()));
        const matches = [...this.#collection(request.tenant_id, request.collection)].filter(
          ([, json]) => JSON.stringify((JSON.parse(json.toString()) as Record<string, unknown>)[request.field]) === wanted,
        );
        return this.#documentPage(matches, request.page);
      }),
      QueryDoc: this.#unary("QueryDoc", (request: wire.QueryDocRequest) => {
        let matches = [...this.#collection(request.tenant_id, request.collection)].filter(([, json]) => {
          const document = JSON.parse(json.toString()) as Record<string, unknown>;
          return request.filters.every((filter) => {
            const field = JSON.stringify(document[filter.field]);
            const values = filter.values_json.map((value) => JSON.stringify(JSON.parse(value.toString())));
            if (filter.operator === 1 || filter.operator === 2) return values.includes(field);
            const needle = String(JSON.parse(values[0] ?? '""')).toLowerCase();
            return String(document[filter.field] ?? "").toLowerCase().includes(needle);
          });
        });
        if (request.sort.length > 0) {
          const level = request.sort[0]!;
          const sign = level.direction === 2 ? -1 : 1;
          matches = [...matches].sort(([, a], [, b]) => {
            const left = (JSON.parse(a.toString()) as Record<string, number>)[level.field]!;
            const right = (JSON.parse(b.toString()) as Record<string, number>)[level.field]!;
            return left < right ? -sign : left > right ? sign : 0;
          });
          const ordered = matches.slice(0, request.page?.limit ?? SERVER_DEFAULT_PAGE);
          return {
            json: ordered.map(([, json]) => json),
            ids: ordered.map(([id]) => id),
            total_count: String(matches.length),
            page: { next_cursor: "" },
          };
        }
        return this.#documentPage(matches, request.page);
      }),
      ListCollections: this.#unary("ListCollections", (request: wire.ListCollectionsRequest) => {
        const prefix = `${request.tenant_id}\u0000`;
        const collections = [...this.documents]
          .filter(([key, documents]) => key.startsWith(prefix) && documents.size > 0)
          .map(([key, documents]) => ({ collection: key.slice(prefix.length), count: String(documents.size) }));
        const result = pageOf(collections, (info) => info.collection, request.page);
        return { collections: result.items, page: { next_cursor: result.next } };
      }),
    };
  }

  #graphService(): grpc.UntypedServiceImplementation {
    const nodeKey = (tenant: string, graph: string, id: string): string => `${tenant}\u0000${graph}\u0000${id}`;
    return {
      PutNode: this.#unary("PutNode", (request: wire.PutNodeRequest) => {
        if (!this.#seen("PutNode", request.tenant_id, `${request.graph}/${request.node_id}`, request.request_id)) {
          this.nodes.set(nodeKey(request.tenant_id, request.graph, request.node_id), Buffer.from(request.json));
        }
        return {};
      }),
      GetNode: this.#unary("GetNode", (request: wire.GetNodeRequest) => {
        const json = this.nodes.get(nodeKey(request.tenant_id, request.graph, request.node_id));
        if (!json) throw new RpcFailure(grpc.status.NOT_FOUND, "node not found");
        return { json };
      }),
      AddEdge: this.#unary("AddEdge", (request: wire.AddEdgeRequest) => {
        const key = nodeKey(request.tenant_id, request.graph, request.edge_id);
        for (const [otherKey, edge] of this.edges) {
          if (
            otherKey !== key &&
            otherKey.startsWith(`${request.tenant_id}\u0000${request.graph}\u0000`) &&
            edge.from === request.from &&
            edge.to === request.to &&
            edge.label === request.label
          ) {
            throw new RpcFailure(grpc.status.ALREADY_EXISTS, "an edge already holds this (from, label, to) triplet");
          }
        }
        // Normalized on write, as the real server does (sorted keys, no whitespace).
        const value = JSON.parse(request.json.toString()) as unknown;
        const normalized = JSON.stringify(sortKeys(value));
        this.edges.set(key, { from: request.from, to: request.to, label: request.label, json: Buffer.from(normalized) });
        return {};
      }),
      GetEdge: this.#unary("GetEdge", (request: wire.GetEdgeRequest) => {
        const edge = this.edges.get(nodeKey(request.tenant_id, request.graph, request.edge_id));
        if (!edge) throw new RpcFailure(grpc.status.NOT_FOUND, "edge not found");
        return edge;
      }),
      DeleteEdge: this.#unary("DeleteEdge", (request: wire.DeleteEdgeRequest) => {
        this.edges.delete(nodeKey(request.tenant_id, request.graph, request.edge_id));
        return {};
      }),
      NeighborsOut: this.#unary("NeighborsOut", (request: wire.NeighborsOutRequest) =>
        this.#neighbors(request.tenant_id, request.graph, request.page, (edge) => edge.from === request.from && edge.label === request.label, (edge) => edge.to),
      ),
      NeighborsIn: this.#unary("NeighborsIn", (request: wire.NeighborsInRequest) =>
        this.#neighbors(request.tenant_id, request.graph, request.page, (edge) => edge.to === request.to && edge.label === request.label, (edge) => edge.from),
      ),
      ListGraphs: this.#unary("ListGraphs", (request: wire.ListGraphsRequest) => {
        const prefix = `${request.tenant_id}\u0000`;
        const graphs = [...new Set([...this.nodes.keys()].filter((key) => key.startsWith(prefix)).map((key) => key.split("\u0000")[1]!))];
        const result = pageOf(graphs, (graph) => graph, request.page);
        return { graphs: result.items, page: { next_cursor: result.next } };
      }),
      ListNodes: this.#unary("ListNodes", (request: wire.ListNodesRequest) => {
        const prefix = `${request.tenant_id}\u0000${request.graph}\u0000`;
        const ids = [...this.nodes.keys()].filter((key) => key.startsWith(prefix)).map((key) => key.slice(prefix.length));
        const result = pageOf(ids, (id) => id, request.page);
        return { node_ids: result.items, page: { next_cursor: result.next } };
      }),
    };
  }

  #neighbors(
    tenant: string,
    graph: string,
    page: wire.PageRequest | undefined,
    matches: (edge: StoredEdge) => boolean,
    other: (edge: StoredEdge) => string,
  ): wire.NeighborsResponse {
    const prefix = `${tenant}\u0000${graph}\u0000`;
    const neighbors = [...this.edges]
      .filter(([key, edge]) => key.startsWith(prefix) && matches(edge))
      .map(([key, edge]) => ({ edge_id: key.slice(prefix.length), node_id: other(edge) }));
    const result = pageOf(neighbors, (neighbor) => neighbor.edge_id, page);
    return { neighbors: result.items, page: { next_cursor: result.next } };
  }

  #fileService(): grpc.UntypedServiceImplementation {
    const fileKey = (tenant: string, bucket: string, id: string): string => `${tenant}\u0000${bucket}\u0000${id}`;
    return {
      Upload: (call: grpc.ServerReadableStream<wire.UploadRequest, wire.Empty>, callback: grpc.sendUnaryData<wire.Empty>) => {
        const messages: wire.UploadRequest[] = [];
        let failed = false;
        let finished = false;
        const fail = (failure: RpcFailure): void => {
          if (failed || finished) return;
          failed = true;
          callback(serviceError(failure) as grpc.ServiceError);
        };
        this.#enter("Upload", call.metadata)
          .then(() => {
            call.on("data", (message: wire.UploadRequest) => {
              if (message.chunk.byteLength > MAX_CHUNK) {
                fail(new RpcFailure(grpc.status.INVALID_ARGUMENT, "chunk exceeds 1 MiB"));
              }
              messages.push(message);
            });
            call.on("end", () => {
              if (failed) return;
              const first = messages[0];
              if (!first) return fail(new RpcFailure(grpc.status.INVALID_ARGUMENT, "empty upload stream"));
              this.uploadFirstMessages.push({ ...first, chunk: Buffer.alloc(0) });
              this.uploadMessageSizes.push(messages.map((message) => message.chunk.byteLength));
              if (first.checksum.byteLength !== 32) {
                return fail(new RpcFailure(grpc.status.INVALID_ARGUMENT, "checksum must be 32 bytes (sha256)"));
              }
              const data = Buffer.concat(messages.map((message) => message.chunk));
              if (BigInt(data.byteLength) !== BigInt(first.size_bytes)) {
                return fail(new RpcFailure(grpc.status.INVALID_ARGUMENT, "size_bytes does not match the bytes received"));
              }
              const key = fileKey(first.tenant_id, first.bucket, first.file_id);
              if (!this.#seen("Upload", first.tenant_id, key, first.request_id)) {
                const now = new Date().toISOString();
                this.files.set(key, {
                  data,
                  contentType: first.content_type,
                  checksum: Buffer.from(first.checksum),
                  createdAt: first.created_at || now,
                  updatedAt: first.updated_at || now,
                });
              }
              finished = true;
              callback(null, {});
            });
            call.on("error", () => {
              failed = true;
            });
          })
          .catch((error: unknown) => fail(error instanceof RpcFailure ? error : new RpcFailure(grpc.status.INTERNAL, String(error))));
      },
      Download: (call: grpc.ServerWritableStream<wire.DownloadRequest, wire.DownloadResponse>) => {
        this.#enter("Download", call.metadata, call.request)
          .then(async () => {
            const file = this.files.get(fileKey(call.request.tenant_id, call.request.bucket, call.request.file_id));
            if (!file) throw new RpcFailure(grpc.status.NOT_FOUND, "file not found");
            const data = this.corruptDownload ? this.corruptDownload(file.data) : file.data;
            for (let offset = 0; offset < data.byteLength; offset += this.downloadChunkBytes) {
              if (call.cancelled) return;
              if (!call.write({ chunk: data.subarray(offset, offset + this.downloadChunkBytes) })) {
                await new Promise((resolve) => call.once("drain", resolve));
              }
            }
            call.end();
          })
          .catch((error: unknown) => {
            const failure = error instanceof RpcFailure ? error : new RpcFailure(grpc.status.INTERNAL, String(error));
            call.emit("error", serviceError(failure));
          });
      },
      Stat: this.#unary("Stat", (request: wire.StatRequest) => {
        const file = this.files.get(fileKey(request.tenant_id, request.bucket, request.file_id));
        if (!file) throw new RpcFailure(grpc.status.NOT_FOUND, "file not found");
        return {
          size_bytes: String(file.data.byteLength),
          content_type: file.contentType,
          checksum: file.checksum,
          created_at: file.createdAt,
          updated_at: file.updatedAt,
        };
      }),
      Delete: this.#unary("Delete", (request: wire.DeleteRequest) => {
        this.files.delete(fileKey(request.tenant_id, request.bucket, request.file_id));
        return {};
      }),
      ListBuckets: this.#unary("ListBuckets", (request: wire.ListBucketsRequest) => {
        const prefix = `${request.tenant_id}\u0000`;
        const buckets = [...new Set([...this.files.keys()].filter((key) => key.startsWith(prefix)).map((key) => key.split("\u0000")[1]!))];
        const result = pageOf(buckets, (bucket) => bucket, request.page);
        return { buckets: result.items, page: { next_cursor: result.next } };
      }),
      ListFiles: this.#unary("ListFiles", (request: wire.ListFilesRequest) => {
        const prefix = `${request.tenant_id}\u0000${request.bucket}\u0000`;
        const ids = [...this.files.keys()].filter((key) => key.startsWith(prefix)).map((key) => key.slice(prefix.length));
        const result = pageOf(ids, (id) => id, request.page);
        return { file_ids: result.items, page: { next_cursor: result.next } };
      }),
    };
  }

  #tenantService(): grpc.UntypedServiceImplementation {
    return {
      ListTenants: this.#unary("ListTenants", (request: wire.ListTenantsRequest) => {
        const tenants = new Set<string>();
        for (const key of [...this.documents.keys(), ...this.nodes.keys(), ...this.files.keys()]) {
          tenants.add(key.split("\u0000")[0]!);
        }
        const result = pageOf([...tenants], (tenant) => tenant, request.page);
        return { tenant_ids: result.items, page: { next_cursor: result.next } };
      }),
    };
  }
}

function sortKeys(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(sortKeys);
  if (value && typeof value === "object") {
    return Object.fromEntries(
      Object.keys(value as Record<string, unknown>)
        .sort()
        .map((key) => [key, sortKeys((value as Record<string, unknown>)[key])]),
    );
  }
  return value;
}
