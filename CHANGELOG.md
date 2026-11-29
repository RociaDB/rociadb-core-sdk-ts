# Changelog

All notable changes to this package are documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [2.0.0] - 2026-11-29

A breaking release. The client speaks the **rocia-db 1.0.0** contract and is
restructured around one method per operation, with options passed last and
positional pagination; authentication, transport and resilience gain the
controls a production deployment needs. Nothing is deprecated: the 1.x names are
gone, and the table below maps every one of them.

### Breaking

- **One method per operation, options last, pagination positional.** Optional
  per-call parameters travel in an options object passed last, and every
  paginated read takes `limit?: number, cursor?: string` as its last two
  arguments instead of a `PageOptions` object.

  | 1.x | 2.0 |
  | --- | --- |
  | `putDocument(t, c, id, value, requestId?)` | `putDocument(t, c, id, value, { requestId })` |
  | `createDocument(t, c, id, value, { nodeLabel, nodeGraph, requestId })` | `putDocument(t, c, id, value, { requestId, nodeBinding: { label, graph } })` — the node write now reuses the document's `requestId` |
  | `deleteDocument(t, c, id, requestId?)` | `deleteDocument(t, c, id, { requestId })` |
  | `findDocumentsByField(t, c, field, value, { limit, cursor })` | `searchDocuments(t, c, field, value, limit, cursor)` |
  | `listDocuments(t, c, { limit, cursor })` | `listDocuments(t, c, limit, cursor)` |
  | `queryDocuments(t, c, { filters, sort, limit, cursor })` | `queryDocuments(t, c, filters, sort, limit, cursor)` |
  | `listCollections(t, { limit, cursor })`, `listGraphs`, `listBuckets` | `listCollections(t, limit, cursor)`, and likewise |
  | `listNodes(t, g, { .. })`, `listFiles(t, b, { .. })` | `listNodes(t, g, limit, cursor)`, `listFiles(t, b, limit, cursor)` |
  | `listTenants({ limit, cursor })` | `listTenants(limit, cursor)` |
  | `neighborsOut(t, g, from, label, { limit, cursor })`, `neighborsIn` | `neighborsOut(t, g, from, label, limit, cursor)`, likewise |
  | `putNode(t, g, id, value, requestId?, signal?)` | `putNode(t, g, id, value, { requestId })` |
  | `getNode(t, g, id, signal?)` | `getNode(t, g, id)` |
  | `addEdge(t, g, edge, signal?)` | `addEdge(t, g, edge)` |
  | `deleteEdge(t, g, id, requestId?)` | `deleteEdge(t, g, id, { requestId })` |
  | `deleteFile(t, b, f, requestId?)` | `deleteFile(t, b, f, { requestId })` |
  | `uploadFileStream({ tenantId, bucket, fileId, sizeBytes, checksum, contentType, requestId }, chunks)` | `uploadFileChunked(t, b, f, chunks, { sizeBytes, checksum, contentType, requestId })` |
  | `uploadFileRaw(messages)` with `RawUploadMessage` | `uploadFileStream(requests)` with `UploadRequest` (every field optional) |
  | `downloadFileStream(t, b, f)` — an async generator | `await downloadFileStream(t, b, f)` — resolves once the stream is open, to an async iterator |
  | `RociaDbClient.connect({ host, auth, connectTimeoutMs })` | `new RociaDbBuilder().host(..).authClientCredentials(..).connectTimeout(..).build()` |
  | `builder.authClientCredentials(url, id, secret, refreshSkewMs)` | `builder.authClientCredentials(url, id, secret)` — refresh is now driven by the token's lifetime |
  | `client.invalidateToken()` | `client.invalidateAuthToken()` |
  | `new TokenManager(config, fetch)` + `initialize()` | `await TokenManager.create(config, { fetch })` |
  | `tokenManager.metadata()` (async) | `tokenManager.metadata()` (sync) |
  | `tokenManager.invalidate()` | `tokenManager.requestRefresh()` |
  | `fetchOAuthToken(config, fetch)` → `{ accessToken, tokenType, expiresIn }` | `fetchToken(config, { fetch })`, same result shape (`TokenResponse`) |
  | `DocumentSortDirection` | `DocumentQuerySortDirection` |
  | `FileMetadata.createdAt` / `updatedAt`: `string` | `FileTimestamp` — `asString()` gives the string 1.x returned |
  | `FileStreamUpload`, `RawUploadMessage`, `PageOptions`, `DocumentQuery`, `RociaDbClientOptions` | removed — see the rows above |

  The upload names swapped on purpose: 1.x's `uploadFileStream` (the assisted
  tier) is now `uploadFileChunked`, and 1.x's `uploadFileRaw` (the raw tier) is
  now `uploadFileStream`: "chunked" names the tier that re-chunks for you, and
  "stream" the one that takes your message stream as is.
  **Porting 1.x upload code by keeping the name `uploadFileStream` silently
  lands on the raw tier** — follow the table.

- **New error kinds.** `RociaDbErrorKind` gains `"config"`, `"io"`,
  `"checksumMismatch"` and `"sizeMismatch"`, and configuration mistakes moved
  out of `"connection"`:

  | Failure | 1.x `kind` | 2.0 `kind` |
  | --- | --- | --- |
  | missing host, host with a path/query/fragment, unparseable host | `connection` | `config` |
  | missing `AUTH_TOKEN_URL` / `AUTH_CLIENT_ID` / `AUTH_CLIENT_SECRET` | `connection` | `config` |
  | zero or negative connect timeout | `connection` (thrown by the setter) | `config` (thrown by `build()`) |
  | failed dial | `connection` | `connection` |
  | a chunk source that throws during `uploadFileChunked` | the source's own error | `io` |

  A `switch` on `kind` should keep a `default` branch: the set may grow.
- **Error messages changed.** A status error now reads
  `"<operation>: <server details>"` (for example
  `"failed to load document: document not found"`) instead of
  `"GetDoc failed"`, and carries the new `operation` field. Encode and decode
  errors name what failed (`context`).
- **Authentication is driven by a background refresh**, not
  by a lazy check before each call: the token is refreshed after two thirds of
  its lifetime, a failed refresh is retried with backoff, and every unary RPC
  answered `UNAUTHENTICATED` refreshes and retries once on its own. Concurrent
  refreshes share one outcome, failure included.
- **`addEdge` now defaults its `requestId` to `add_edge:<uuid>`** instead of a
  bare UUID, on the single and batch paths alike.
- **Builder setters no longer validate.** `connectTimeout(0)` used to throw at
  once; every value is now checked by `build()`.
- The pure helpers 1.x exported from `client.js` for its own tests
  (`computeOrValidateChecksum`, `requireChecksumLength`, `requireStreamChecksum`,
  `rechunkToUploadSize`, `buildUploadStreamRequests`, `buildRawUploadRequests`,
  `pageRequest`, `validateFileSize`, `parseUint64`) are no longer reachable
  from the package root; they were never part of the documented API.
- **Node.js 22 or newer is required** (`engines.node` is `>=22`, from `>=20`).
  Node.js 20 reached end of life on 2026-04-30 and no longer receives security
  fixes; CI now tests 22, 24 and 26.

### Added

- **Compatibility with rocia-db 1.0.0**: `proto/upstream/v1/upstream.proto` is
  a byte-for-byte copy of the contract published in
  [`rociadb-sdks`](https://github.com/RociaDB/rociadb-sdks) for that release
  (`proto/v1.0.0/rocia.proto`), adding `GetEdge`, document `ids`, file
  `created_at` / `updated_at`, and an `optional` page limit. `proto/CONTRACT`
  names the version, and `npm run check:proto` — run in CI — fails if the copy
  drifts from the published one.
- `getEdge<T>(t, g, edgeId)` → `Edge<T>` (`edgeId`, `from`, `to`, `label`,
  `value`), the 23rd RPC.
- `DocumentPage.ids`: the id each document on a `listDocuments`,
  `searchDocuments` or `queryDocuments` page is stored under, `ids[i]` naming
  `items[i]`. Empty from a server older than 1.0.0; any other mismatched length
  is refused with `kind: "decode"`.
- `timestamps: { createdAt, updatedAt }` on `FileUploadOptions` and
  `FileStreamUploadOptions`, to record a file's dates instead of the time of the
  upload. A `FileMetadata`'s timestamps can be passed straight in.
- `FileTimestamp`, the type of `FileMetadata.createdAt` / `updatedAt`: the raw
  string (`asString()`, `toString()`, `toJSON()`), parsed on demand as RFC 3339
  by `toDate()` and `unixNanos()` (`bigint`), with every field range-checked,
  leap seconds rejected and pre-1970 instants supported. A bad value fails the
  accessor with `kind: "decode"`, never `statFile`.
- `downloadFileVerified(t, b, f)` and `downloadFileVerifiedTo(t, b, f, writer)`:
  stat first, then check the byte count (`kind: "sizeMismatch"`) and the SHA-256
  (`kind: "checksumMismatch"`, with `expectedChecksum` / `actualChecksum`). The
  `To` variant writes into a Node.js `Writable` or a WHATWG `WritableStream`
  with backpressure and no buffering, and resolves to the byte count.
- `neighborNodesOut` / `neighborNodesIn`: one neighbor page plus each
  neighbor's node payload, bounded by `limit`.
- `client.retry(policy, operation)` with `RetryPolicy` (`maxAttempts`,
  `baseDelayMs`, `maxDelayMs`, `retryUnavailable`): replays `ABORTED` (and
  optionally `UNAVAILABLE`) with exponential backoff and full jitter.
- `RociaDbError` predicates: `isUnauthenticated()`, `isPermissionDenied()`,
  `isNotFound()`, `isInvalidArgument()`, `isAlreadyExists()`, `isAborted()`; and
  the fields `operation`, `context`, `expectedSize`, `actualSize`,
  `expectedChecksum`, `actualChecksum`.
- Builder settings: `requestTimeout(ms)` (a per-attempt deadline on every unary
  RPC), `tlsConfig(credentials)`, `http2KeepAlive(intervalMs, timeoutMs)`,
  `maxDecodingMessageSize(bytes)`, `maxFileBytes(bytes)` (5 GiB by default), and
  `buildWithChannel(channel)`. grpc-js reads the decoding limit from the channel,
  so `buildWithChannel` refuses a `maxDecodingMessageSize` with `kind: "config"`
  rather than ignoring it: set `grpc.max_receive_message_length` on the channel.
- Token handling for streaming calls: every upload and download refreshes first
  when less than five seconds of the token's lifetime is left; `uploadFile` and
  the call opening a download retry once on `UNAUTHENTICATED`, `uploadFile`
  under the same `requestId`.
- `TokenManager.ensureFresh(marginMs)`, `refreshInterval()`,
  `spawnRefresh(intervalMs)` → `TokenRefreshGuard`, and `requestRefresh()`.
- Lenient token responses: `expires_in` as a number or a numeric string (300 s
  assumed, with a warning, when absent), `token_type` defaulting to `Bearer`, and
  a 30-second deadline on every token request.
- `util.inspect(client)` reports the host and whether auth is enabled, never a
  credential.
- Debug logging through `NODE_DEBUG=rociadb`: one line per RPC with its
  identifiers and no payloads.
- An integration suite running the real client against an in-process gRPC server
  and a mock OAuth2 identity provider (`src/test/support/`), a GitHub Actions
  workflow (typecheck, tests on Node.js 22, 24 and 26, package contents, and the
  contract check), and this changelog.

### Changed

- `@grpc/grpc-js` is required at `^1.14.7` (from `^1.14.0`): 1.14.0–1.14.4 are
  affected by GHSA-m9gg-hp2v-232j and GHSA-f596-whhp-79r4, which `npm audit`
  rates high. Both concern grpc-js' server side, which the SDK only uses in its
  tests, but the package no longer allows the affected releases.

- `uploadFileChunked` (1.x's `uploadFileStream`) **agrees with the server about
  what happened**: the chunk that completes the declared size is held until the
  source confirms it is finished, so an over-declared upload is refused before
  the server ever has a complete stream, and every client-side failure cancels
  the call, so nothing is published. A source that throws after its last
  declared byte is forgiven (with a warning) — except for a zero-byte
  declaration, which would otherwise publish an empty file over a stored one.
- `uploadFile` hashes a large buffer one megabyte at a time, yielding to the
  event loop in between, instead of blocking it for the whole digest.
- `putNodes` / `addEdges` keep writes to the same id in order and encode every
  payload before sending anything.
- The four service clients share one channel; `close()` stops the background
  refresh and closes it (and leaves a `buildWithChannel` channel open).
- The client is configured, validated and dialed in that order: every `config`
  error is reported before a socket is opened.

### Removed

- `createDocument`, `findDocumentsByField`, `uploadFileRaw`,
  `RociaDbClient.connect`, `invalidateToken`, `fetchOAuthToken`,
  `TokenManager.initialize` / `invalidate`, the `signal` parameters of `putNode`,
  `getNode` and `addEdge`, and the types listed in the migration table.
- **The `@rocia/rociadb-sdk/proto` subpath export.** It exposed the raw
  generated message shapes and service clients, outside semver. The contract is
  now public in [`rociadb-sdks`](https://github.com/RociaDB/rociadb-sdks)
  (`proto/v1.0.0/rocia.proto`): a caller who needs raw gRPC types generates them
  from that file.

## [1.0.0]

First stable release. See the
[repository history](https://github.com/RociaDB/rociadb-core-sdk-ts/commits/main)
for what it contained.
