# RociaDB TypeScript SDK

Typed, Promise-based Node.js client for RociaDB's gRPC upstream services:
documents, graph, files and tenants — all 23 RPCs behind one client.

The SDK handles connection setup, OAuth2 client-credentials authentication with
automatic token refresh, JSON encoding and decoding of payloads, pagination
bookkeeping and the file-upload wire contract, so callers work with plain
TypeScript values instead of hand-building protobuf messages.

It speaks the gRPC contract of **rocia-db 1.0.0**: the `.proto` in
[`proto/`](proto/) is a byte-for-byte copy of the one in the Rust SDK
([`rociadb-core-sdk-rust`](https://github.com/RociaDB/rociadb-core-sdk-rust) at
`v2.0.0`), itself a copy of the server's at `v1.0.0`. An older server still
answers every call; it just leaves out what 1.0.0 added — document ids on
listings, and caller-supplied file dates.

**Version 2.0.0 has the same interface as the Rust SDK 2.0.0**: the same
methods with the same arguments in the same order, spelled in camelCase, the
same option and input shapes, and the same error causes. See
[Parity with the Rust SDK](#parity-with-the-rust-sdk) for the few places the two
languages legitimately differ, and [`CHANGELOG.md`](CHANGELOG.md) for the
migration from 1.x.

## Contents

- [Installation](#installation)
- [Quick start](#quick-start)
- [Conventions](#conventions)
- [Authentication](#authentication)
- [Errors and retries](#errors-and-retries)
- [Documents](#documents)
- [Graph](#graph)
- [Files](#files)
- [Tenants](#tenants)
- [Transport and TLS](#transport-and-tls)
- [Raw protobuf access](#raw-protobuf-access)
- [Parity with the Rust SDK](#parity-with-the-rust-sdk)
- [Development](#development)

## Installation

```bash
npm install @rocia/rociadb-sdk
```

Node.js 20 or newer. The SDK uses `@grpc/grpc-js` and is meant for Node.js
services, workers and CLIs; it does not run in a browser. A complete project
wired against it is available as a starting point:
[`example-ts-project`](https://github.com/RociaDB/example-ts-project).

## Quick start

```ts
import { RociaDbBuilder } from "@rocia/rociadb-sdk";

const client = await new RociaDbBuilder()
  .host("http://127.0.0.1:50051")
  .authClientCredentials("https://example.com/token", "client-id", "client-secret")
  .build();

// Write a document, and bind a graph node to it in the same call.
await client.putDocument("tenant-1", "products", "sku-123", { sku: "sku-123", label: "Widget" }, {
  nodeBinding: { label: "product", graph: "catalog" },
});

// Read it back, typed.
interface Product { sku: string; label: string }
const product = await client.getDocument<Product>("tenant-1", "products", "sku-123");

// Write a second node and relate the two.
await client.putNode("tenant-1", "catalog", "group:grp-1", { name: "Widgets" });
await client.addEdge("tenant-1", "catalog", {
  edgeId: "edge-1",
  from: "product:sku-123",
  to: "group:grp-1",
  label: "belongs_to",
  value: { weight: 1 },
});

// Upload a file: the SHA-256 digest and the 1 MiB chunking are handled here.
await client.uploadFile("tenant-1", "assets", "manual.txt", Buffer.from("hello RociaDB"), {
  contentType: "text/plain",
});

client.close();
```

Build one client and share it: every method is safe to call concurrently. Call
`close()` on shutdown to stop the background token refresh and close the
channel (the refresh timer never keeps the process alive on its own).

## Conventions

### One method per operation

There is exactly one method per server operation. Everything optional travels in
an options or input object passed as the **last** argument:

- `WriteOptions` (`{ requestId? }`) for a write whose only tunable is its
  idempotency key: `deleteDocument`, `putNode`, `deleteEdge`, `deleteFile`.
- `DocumentWriteOptions` (`{ requestId?, nodeBinding? }`) for `putDocument`.
- `FileUploadOptions` and `FileStreamUploadOptions` for the two assisted
  uploads.
- `NodeInput` and `EdgeInput` carry one node or edge to write, by name rather
  than as a run of same-typed positional arguments.

Reads that decode a payload are generic over the result type:
`getDocument<Product>(..)`, `getNode<T>(..)`, `getEdge<T>(..)`; the SDK does not
validate payloads at runtime. Pagination is positional (`limit?: number,
cursor?: string`, always the last two arguments), and `tenantId` is the first
argument of every tenant-scoped call. Durations are milliseconds, and `uint64`
values (sizes, counts) are `bigint`.

### Idempotency keys

The server deduplicates a write on `(tenant, operation, target, requestId)`.
Left unset, the SDK mints a fresh `"<operation>:<uuid>"` key per call, which
protects against a network replay of one call but not against the caller
issuing the same logical write twice. Supply your own — and reuse it on every
retry — whenever a replay after a timeout must not write twice:

```ts
await client.putDocument("tenant-1", "products", "sku-123", { sku: "sku-123" }, {
  requestId: "reindex-job-42:sku-123",
});
await client.deleteDocument("tenant-1", "products", "sku-124", { requestId: "cleanup-7:sku-124" });
```

| Call | Generated `requestId` |
| ---- | --------------------- |
| `putDocument` | `put_document:{collection}:<uuid>` |
| `deleteDocument` | `delete_document:{collection}:<uuid>` |
| `putNode`, `putNodes` | `put_node:<uuid>` |
| `addEdge`, `addEdges` | `add_edge:<uuid>` |
| `deleteEdge` | `delete_edge:<uuid>` |
| `uploadFile`, `uploadFileChunked` | `upload_file:<uuid>` |
| `deleteFile` | `delete_file:<uuid>` |

`putDocument` with a `nodeBinding` issues two writes and reuses the one key for
both (the dedup scope includes the operation, so they cannot collide, and
replaying the whole call stays idempotent). `uploadFileStream` generates
nothing: it forwards what you put on the stream. Markers expire after the
server's `gc.request_ttl_secs`, 24 hours by default.

### Pagination

Every paginated read returns `Page<T>` (`items`, `nextCursor`), except the three
document reads that also report a total, which return `DocumentPage<T>`
(`items`, `nextCursor`, `totalCount`, `ids`). **An absent `nextCursor` is the
only end-of-list signal** — a page can legitimately be short or empty
mid-listing:

```ts
let cursor: string | undefined;
do {
  const page = await client.listDocuments<Product>("tenant-1", "products", 100, cursor);
  page.items.forEach((product, index) => console.log(page.ids[index], product));
  cursor = page.nextCursor;
} while (cursor);
```

The SDK always sends an explicit limit — 20 when you give none — so the page
size never depends on the server's own default. A limit of zero is refused
locally (`kind: "validation"`); the server's ceiling (`limits.max_page_size`,
200 by default) is configurable and left to the server. Cursors are opaque:
pass them back unchanged, to the same call with the same arguments.

## Authentication

`RociaDbBuilder` enables OAuth2 client-credentials auth by default, reading
`AUTH_TOKEN_URL`, `AUTH_CLIENT_ID` and `AUTH_CLIENT_SECRET` from the environment
unless `authClientCredentials` supplies them. `build()` fetches the first token;
from then on:

- a background refresh replaces the token after two thirds of its lifetime,
  and retries a failed refresh with exponential, jittered backoff (about 1 s,
  2 s, 4 s … up to 30 s) until one succeeds;
- **every unary RPC answered `UNAUTHENTICATED` refreshes the token and retries
  itself exactly once** — seeing that status therefore means the refreshed
  credential was rejected too;
- every streaming call refreshes first when less than five seconds of its
  token's lifetime is left, and `uploadFile` and the call that opens a download
  also retry once on `UNAUTHENTICATED`. Only `uploadFileChunked` and
  `uploadFileStream` are left to retry by hand: the SDK cannot re-read a source
  you handed over.

Concurrent refreshes coalesce into one request to the IdP, a failed one
included. The token response is read leniently: `expires_in` may be a number or
a numeric string (300 seconds is assumed, with a warning, when it is missing)
and `token_type` defaults to `Bearer`.

`client.refreshAuthToken()` refreshes now and waits; `client.invalidateAuthToken()`
only wakes the background refresh and returns at once. Both are no-ops with
`disableAuth()`, which turns the whole mechanism off for a controlled local
deployment. For tokens outside a client, `fetchToken` and `TokenManager` are
exported too.

`UNAUTHENTICATED` means "renew your token"; `PERMISSION_DENIED` means the token
is valid but lacks the scope, and no refresh will help. `tenantId` is a
business-level partition, **not a security boundary**: any authenticated client
can address any tenant, and per-customer authorization is the calling
application's responsibility.

The SDK never logs a token, a client secret, a client id or a token URL. Debug
lines (one per RPC, identifiers only, no payloads) appear with
`NODE_DEBUG=rociadb`; warnings go to `console.warn` and are reserved for things
the SDK worked around on its own (auth disabled, a non-`https` token URL, a
failed background or pre-flight refresh, a missing `expires_in`).

## Errors and retries

Every failure is a `RociaDbError`. Its `kind` names the cause:

| `kind` | Meaning |
| --- | --- |
| `"status"` | The server answered with a non-OK gRPC status: `code`, `reason` (the server's `reason` trailer) and `operation` are set. A connection lost after the client was built arrives here as `UNAVAILABLE`. |
| `"config"` | A configuration mistake: missing or malformed host, missing `AUTH_*` value, zero timeout, zero `maxFileBytes`. |
| `"connection"` | The initial dial failed. |
| `"auth"` | The IdP failed or refused. |
| `"encode"` / `"decode"` | A value could not be serialized to JSON, or a response could not be decoded. `context` says what. |
| `"io"` | An I/O handle you supplied failed: an upload source that threw, a download writer that refused bytes. `context` says which. |
| `"validation"` | A client-side rule on one call's arguments: page limit, file size, checksum length, a chunk source whose size disagrees with `sizeBytes`. |
| `"checksumMismatch"` / `"sizeMismatch"` | A verified download did not match what `statFile` reported. `expectedChecksum`/`actualChecksum` or `expectedSize`/`actualSize` are set. |

Predicates cover the codes worth branching on: `isUnauthenticated()`,
`isPermissionDenied()`, `isNotFound()`, `isInvalidArgument()`,
`isAlreadyExists()`, `isAborted()`.

```ts
import { RociaDbError } from "@rocia/rociadb-sdk";

try {
  await client.getDocument("tenant-1", "products", "sku-123");
} catch (error) {
  if (error instanceof RociaDbError && error.isNotFound()) {
    // "absent" is usually a value in your domain, not a failure
  } else {
    throw error;
  }
}
```

`ABORTED` is the one status the server expects every caller to replay, on reads
as well as writes. `client.retry(policy, operation)` replays while the operation
fails with `ABORTED` (and `UNAVAILABLE` with `retryUnavailable: true`), with
exponential backoff and full jitter. Build the idempotency key **once, outside
the closure**:

```ts
const options = { requestId: "import-batch-7:node-1" };
await client.retry({ maxAttempts: 5, baseDelayMs: 50 }, () =>
  client.putNode("tenant-1", "catalog", "node-1", { ok: true }, options),
);
```

Defaults: `maxAttempts: 3`, `baseDelayMs: 100`, `maxDelayMs: 2000`,
`retryUnavailable: false`. A server-side `UNAVAILABLE` can follow a write that
landed, so only enable it for reads and for writes with a caller-supplied
`requestId`.

The 1.0.0 server's `reason` values: `invalid_argument`, `not_found`,
`already_exists`, `permission_denied`, `unauthenticated`, `internal`, plus
`tenant_purging`, `installation_purging`, `installation_purged`
(`FAILED_PRECONDITION`), `storage_quota_exceeded`, `disk_full`
(`RESOURCE_EXHAUSTED`), and `write_timeout`, `storage_unavailable`,
`purge_marks_stale` (`UNAVAILABLE`).

### Timeouts

`connectTimeout` bounds the dial (10 000 ms by default) and `requestTimeout`
puts a deadline on every unary RPC (opt-in, no default). An expired deadline
fails with `kind: "status"` and `code === grpc.status.DEADLINE_EXCEEDED`, and is
**per attempt** (the retry after `UNAUTHENTICATED` gets a fresh one). File
transfers are deliberately not covered; bound those yourself.

## Documents

```ts
await client.putDocument(tenantId, collection, documentId, value, options?); // complete replacement
await client.getDocument<T>(tenantId, collection, documentId);
await client.deleteDocument(tenantId, collection, documentId, options?);      // idempotent
await client.listDocuments<T>(tenantId, collection, limit?, cursor?);
await client.searchDocuments<T>(tenantId, collection, field, value, limit?, cursor?);
await client.queryDocuments<T>(tenantId, collection, filters, sort, limit?, cursor?);
await client.listCollections(tenantId, limit?, cursor?);
```

- `putDocument` replaces the whole body — there is no merge. Read, change and
  write back to update part of a document.
- With a `nodeBinding`, the node `"{label}:{documentId}"` carrying
  `{ collection, id }` is upserted after the document. The two writes are **not
  atomic**; replaying the call is safe.
- Deletes are idempotent: deleting a missing document succeeds, so a wrong id is
  not reported.
- `ids[i]` is the id `items[i]` is stored under — the only way to learn it for a
  document whose JSON does not repeat it. It is empty from a server older than
  1.0.0.
- `totalCount` is free on `listDocuments`, a count of matching index entries on
  `searchDocuments`, and **expensive** on `queryDocuments` (the server filters
  the whole candidate set): cache it rather than polling.

```ts
const page = await client.queryDocuments<Product>(
  "tenant-1",
  "products",
  [
    { field: "category", operator: "eq", values: ["tools"] },
    { field: "label", operator: "contains", values: ["wid"] },
  ],
  [{ field: "price", direction: "asc" }],
  50,
);
```

Filters combine with AND; `"in"` takes the set to match. A `"contains"` term
shorter than three characters is not indexable, and a query in which no filter
is indexable is refused with `INVALID_ARGUMENT` — pair a short term with an
`"eq"` or `"in"` filter. Results are always tie-broken by document id, so
ordering is stable across pages.

## Graph

```ts
await client.putNode(tenantId, graph, nodeId, value, options?);
await client.getNode<T>(tenantId, graph, nodeId);
await client.putNodes(tenantId, graph, nodes);           // NodeInput[]
await client.addEdge(tenantId, graph, edge);             // EdgeInput
await client.addEdges(tenantId, graph, edges);
await client.getEdge<T>(tenantId, graph, edgeId);        // Edge<T>
await client.deleteEdge(tenantId, graph, edgeId, options?); // idempotent
await client.neighborsOut(tenantId, graph, from, label, limit?, cursor?);
await client.neighborsIn(tenantId, graph, to, label, limit?, cursor?);
await client.neighborNodesOut<T>(tenantId, graph, nodeId, label, limit?, cursor?);
await client.neighborNodesIn<T>(tenantId, graph, nodeId, label, limit?, cursor?);
await client.getOutgoingNeighborNodes<T>(tenantId, graph, nodeId, label);
await client.getIncomingNeighborNodes<T>(tenantId, graph, nodeId, label);
await client.listGraphs(tenantId, limit?, cursor?);
await client.listNodes(tenantId, graph, limit?, cursor?);
```

- A `(from, label, to)` triplet designates at most one edge: a second edge id
  on a taken triplet fails with `ALREADY_EXISTS`; reusing an edge id on its own
  triplet replaces its properties.
- `getEdge` returns the same fields `addEdge` takes, so an edge can be read and
  written back. Its JSON is normalized on write (sorted keys, no whitespace).
- `putNodes` / `addEdges` run at most ten RPCs at once, encode every payload
  before sending anything, and keep writes to the same id in order. They are
  **not atomic**: the first failure cancels the calls in flight and is thrown.
- `neighborNodesOut` / `neighborNodesIn` fetch one neighbor page and the node
  payload of each neighbor on it (ten at a time, order preserved): the cost is
  bounded by `limit`. `getOutgoingNeighborNodes` / `getIncomingNeighborNodes`
  walk **every** page first — unbounded, so prefer the paged form for a node
  whose degree you do not control.

## Files

### Three upload tiers

| Method | What it does |
| --- | --- |
| `uploadFile(t, b, f, bytes, options?)` | In-memory `Uint8Array`. Chunked at 1 MiB, SHA-256 computed unless `options.checksum` gives it, checked against `maxFileBytes`, and replayed once on `UNAUTHENTICATED` under the same `requestId`. |
| `uploadFileChunked(t, b, f, chunks, options)` | Assisted streaming from an `AsyncIterable<Uint8Array>` (or `Iterable`) of any piece size — a `fs.createReadStream()` works as is. Re-chunked to 1 MiB, never more than one chunk buffered, total checked against `options.sizeBytes`; you supply the 32-byte `options.checksum`. |
| `uploadFileStream(requests)` | Raw escape hatch: every `UploadRequest` goes on the wire as given — no re-chunking, no validation, no generated `requestId`. You own the whole contract. |

```ts
import { createHash } from "node:crypto";
import { createReadStream } from "node:fs";
import { stat } from "node:fs/promises";

const path = "./video.mp4";
const hash = createHash("sha256");
for await (const piece of createReadStream(path)) hash.update(piece);

await client.uploadFileChunked("tenant-1", "media", "video.mp4", createReadStream(path), {
  sizeBytes: BigInt((await stat(path)).size),
  checksum: hash.digest(),
  contentType: "video/mp4",
});
```

`uploadFileChunked` agrees with the server about what happened: a source with
more bytes than declared, or fewer, fails with `kind: "validation"`, and one
that throws fails with `kind: "io"` — and in every case the call is cancelled,
so **nothing is published**. A source that throws after its last declared byte
was read is forgiven (with a warning) and the upload completes.

`timestamps: { createdAt, updatedAt }` records a file's dates instead of the
time of the upload — a restore, or a copy between installations. Both must be
RFC 3339; a `FileMetadata`'s timestamps can be passed straight in. Leave it
unset for a new file.

Replacing a `fileId` is atomic: a download that starts before the commit serves
the old version, one that starts after serves the new one, never a mix.

### Downloads

| Method | Bounded by | Verified |
| --- | --- | --- |
| `downloadFileStream(t, b, f)` → `AsyncIterableIterator<Uint8Array>` | one chunk | no |
| `downloadFile(t, b, f)` → `Uint8Array` | **nothing** | no |
| `downloadFileVerified(t, b, f)` → `Uint8Array` | the stored size | yes |
| `downloadFileVerifiedTo(t, b, f, writer)` → `bigint` bytes written | one chunk | yes |

```ts
import { createWriteStream } from "node:fs";
import { rename } from "node:fs/promises";

const out = createWriteStream("./report.pdf.part");
await client.downloadFileVerifiedTo("tenant-1", "docs", "report.pdf", out);
out.end();
await rename("./report.pdf.part", "./report.pdf");
```

The verified downloads stat the file first, then check the byte count (`kind:
"sizeMismatch"`, raised the moment it overshoots) and the SHA-256
(`"checksumMismatch"`). They prove the bytes received are the bytes the
uploader **declared** — the server never checks a checksum against the payload —
so they catch storage corruption and truncation, not an uploader whose digest
was wrong to begin with. `downloadFileVerifiedTo` accepts a Node.js `Writable` or
a WHATWG `WritableStream`, waits for it to accept each chunk, and leaves it open;
since a digest is only known at the last byte, **a failed verification has
already written bytes** — write to a temporary name and rename on success.

`downloadFileStream`'s opening call is replayed once on `UNAUTHENTICATED`;
`break` out of the loop to cancel the transfer.

### Metadata and listing

`statFile` returns `FileMetadata`: `sizeBytes` (`bigint`), `contentType`,
`checksum`, and `createdAt` / `updatedAt` as `FileTimestamp`. Nothing in the
`.proto` states the timestamps' format, so they are kept raw — `asString()` —
and parsed on demand as RFC 3339: `toDate()` (millisecond precision) or
`unixNanos()` (`bigint`). An unreadable value fails the accessor with `kind:
"decode"`, never the `statFile` call. `listBuckets`, `listFiles` and
`deleteFile` (idempotent) complete the service.

## Tenants

`listTenants(limit?, cursor?)` lists the tenant ids known to the deployment. It
is not scoped to a tenant and not access-controlled: any authenticated token can
call it.

## Transport and TLS

RociaDB does not implement TLS itself: the server listens in plaintext, and in
production TLS terminates at a reverse proxy in front of it. Connect to that
proxy with `https://` (typically port 443); the proxy must speak HTTP/2 end to
end, or every call fails, usually with `UNAVAILABLE`.

```ts
import * as grpc from "@grpc/grpc-js";

const client = await new RociaDbBuilder()
  .host("https://rociadb.internal:443")
  .tlsConfig(grpc.credentials.createSsl(privateCaPem))  // private CA, or mTLS with key + cert
  .http2KeepAlive(30_000, 5_000)                        // through a NAT or load balancer
  .connectTimeout(3_000)
  .requestTimeout(10_000)
  .maxDecodingMessageSize(16 * 1024 * 1024)             // above grpc-js' 4 MiB default
  .maxFileBytes(1024n ** 3n)                            // refuse uploads over 1 GiB locally
  .build();
```

The host accepts a scheme, a hostname and a port, nothing else: a path, query
string or fragment is a `kind: "config"` error rather than silently dropped. TLS
only applies to an `https://` host. `buildWithChannel(channel)` builds a client
on a `grpc.Channel` you created (a custom resolver, a Unix socket, an
in-process test server): auth, `requestTimeout` and `maxFileBytes` still apply,
the channel's own settings stand, and `close()` leaves it open.

## Raw protobuf access

The generated message shapes and service client interfaces are exported under
the `@rocia/rociadb-sdk/proto` subpath (`loadRociaPackage`,
`createServiceClients`, and the request/response interfaces), for a caller who
needs a custom gRPC client against the same `.proto`. That subpath is **not**
covered by semantic versioning: it reflects `@grpc/proto-loader`'s output and
can change in any release.

## Parity with the Rust SDK

The two SDKs cover the same 23 RPCs with the same methods, argument order,
options and error causes. Names translate mechanically (`put_document` ↔
`putDocument`, `download_file_verified_to` ↔ `downloadFileVerifiedTo`,
`RociaDbError::ChecksumMismatch` ↔ `kind: "checksumMismatch"`). Where the
languages differ:

| Rust | TypeScript | Why |
| --- | --- | --- |
| Options structs built with `new()` + `with_*` setters | Plain option objects: `{ requestId, nodeBinding }` | Each language's idiom; the fields are the same. |
| `Option<u32>` limit, `Option<&str>` cursor | `limit?: number, cursor?: string` | Same positions. |
| `Duration` | milliseconds (`number`) | |
| `u64` | `bigint` | Preserves the full `uint64` range. |
| `RociaDbError` enum, `match` on variants | One `RociaDbError` class, narrow on `error.kind` | `instanceof` keeps working; `tsc` checks exhaustiveness on the union. |
| `Result<T>` | a rejected `Promise` | |
| Drop the last client clone | `client.close()` | No RAII in JavaScript. |
| `FileTimestamp::system_time()` | `FileTimestamp.toDate()` | `Date` is millisecond-precise; `unixNanos()` keeps nanoseconds in both. |
| `FileStreamUploadOptions::with_timestamps(c, u)` | `timestamps: { createdAt, updatedAt }` | One field, so one without the other is not representable. |
| `upload_file_chunked` takes `Stream<Item = io::Result<Bytes>>` | `uploadFileChunked` takes `AsyncIterable<Uint8Array>` | A throwing iterator plays the role of an `Err` item. |
| `download_file_stream` → `Streaming<DownloadResponse>` | `downloadFileStream` → `AsyncIterableIterator<Uint8Array>` | Chunks directly. |
| `download_file_verified_to(.., &mut impl AsyncWrite)` | `downloadFileVerifiedTo(.., Writable \| WritableStream)` | |
| `tls_config(ClientTlsConfig)` | `tlsConfig(grpc.ChannelCredentials)` | |
| `build_with_channel(Channel)` | `buildWithChannel(grpc.Channel)` | `maxDecodingMessageSize` cannot apply there: grpc-js reads it from the channel. |
| `TokenManager::new(http, url, id, secret)` | `TokenManager.create(credentials, options?)` | |
| `SecretString` for secrets | plain `string` | JavaScript has no zeroizing string; the SDK still never logs one. |
| Generated module private | `@rocia/rociadb-sdk/proto` subpath | Kept, outside semver. |

## Development

```bash
mise install
mise run check
```

Without mise: `npm ci`, `npm run typecheck`, `npm test` and `npm pack --dry-run`.
`npm test` builds the package and runs the unit tests and the integration suite,
which drives the real client against an in-process gRPC server and a mock OAuth2
identity provider (`src/test/support/`), both bound to `127.0.0.1` — nothing
needs to be installed or running.

`proto/upstream/v1/upstream.proto` is mirrored byte for byte from the Rust SDK;
change it there first. See [`CHANGELOG.md`](CHANGELOG.md) when upgrading.

Copyright 2026 RociaDB SAS. Licensed under Apache-2.0.
