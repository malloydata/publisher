<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# API overview: planned (v1)

> **Planned, not served.** This describes `/api/v1` as the [v1 plan](publisher-v1.md) designs it. No release serves it
> yet: the live API is `/api/v0`, described in [api-overview.md](api-overview.md), with its spec at `/api-doc.yaml`.
> When v1 ships, this page replaces that one.
>
> What this is: the shape of Publisher's planned programmatic surfaces — the resource model, the REST API at
> `/api/v1`, the MCP tools, and the API explorer. The design decisions behind v1 are recorded in
> [the plan's decision register](publisher-v1.md#6-decisions).
> The plan that builds this API, moves every client to it and retires v0 in Publisher 1.0.0 is [publisher-v1.md](publisher-v1.md).
> The whole API is reviewed and simplified [before any of it is built](publisher-v1.md#before-any-code-the-api-review),
> so what follows may get smaller. Its routes ship as 0.32.x patches at the earliest, after a change to the release rules, marked preview until all of v1 is served.

## Two surfaces

| Surface      | Port                         | For                                                                                                                                                                       |
| ------------ | ---------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **REST API** | `4000` (base path `/api/v1`) | Applications, reports, scripts, and unattended agents: list content, compile models, run queries. See the [REST loop](ai-agents.md#unattended-and-one-shot-agents-the-rest-loop). |
| **MCP API**  | `4040` (`/mcp`)              | AI agents in interactive sessions: discovery, query, and authoring over the [Model Context Protocol](https://modelcontextprotocol.io). See [ai-agents.md](ai-agents.md).   |

Both read and write the same resources, in the same vocabulary. Neither surface authenticates callers — put the server
behind your own gateway before exposing it beyond localhost ([security-posture.md](security-posture.md)).

**Once v1 ships, the previous API, `/api/v0`, is deprecated as a whole.** It keeps working, takes bug fixes only, and every response
carries `Deprecation` and `Link` headers, and from release R a `Sunset` header with the date it is removed in Publisher
1.0.0, 90 days after release R; the release notes announce that date once every first-party client has moved. Its spec will then be served at `/api-doc.v0.yaml`. `GET /status` will answer on both base paths: in the v1 shape here, and in v0's
shape, with additive fields only, on v0.

## The model

```
Environment                     a namespace for packages and connections; the unit of tenancy
├── Connection                  a warehouse handle the models read; its settings in a block named by its `type`
│   ├── schemas / tables        what the connection can read
│   └── :run-sql                ad-hoc SQL: run, or describe a statement's columns
├── destinations                where materialization builds write; a field of the environment, not a connection
└── Package                     a record with pointers (source, description, latestVersionId); holds no content
    ├── runs                    attempts to build a slot's persisted sources, each with a manifest
    └── Version                 an immutable snapshot of the package's content; `latest` is a reserved segment
        ├── models              compiled sources, views and givens; :query; :compile
        ├── reports             a `.malloy` file with an `## artifact` tag (grid or linear); the report write
        ├── data-apps           the catalog of HTML data apps; pages are served outside the API (`DataApp.url`)
        ├── data-files          embedded CSV, Parquet, JSON and Excel files
        ├── workflows, skills   what the package declares for agents: workflows; the guides in force
        ├── entities, classification, index
        ├── build-plan, status  the build plan; this server's serving state, with its bindings
        ├── contract            the input contract this server holds, which a host reads and stores
        ├── :unload, :reload
        └── connections         the version's own `duckdb` sandbox over its data files
```

Every content read is of exactly one version, named in the path. A live (watched) package has one pseudo-version,
`live`, which names content and has no record. A publish (a re-fetch of the recorded source that finds it changed is
one) and a report write each make a version; nothing edits one in place, and undo is pointing `latestVersionId` back at
the version's `parentVersionId`. A slot is what one run at a time may build: the package under `scope: package`, one
version under `scope: version`.

## The grammar

These are the rules the spec's `info` states, in the same words where they can be.

- **Path names.** Paths are kebab-case; parameters and fields are camelCase. `{xName}` is a named resource,
  `{versionId}` and `{runId}` are ids, and `{path}` is a file's version-relative path (relative to the version's root,
  `/`-separated; every path in a body is version-relative too, but a data app's `path`, relative to `public/`, and a
  skill file's, relative to its skill's directory). `{path}` spans segments: send its `/` literally (the server
  also decodes `%2F` within it as `/`), and a `:verb` follows its last segment. A path has no empty, `.` or `..` segment, no leading `/`, and no
  `\`, `:` or control character.
- **Reads change no record.** A `GET` may load the version, or start work a `profile=light` publish deferred, which only
  `VersionStatus` and the deferred part's own `status` show. `POST …/versions/{versionId}:reload` makes no version: on a live package it is the
  edit loop, a recompile from the author's files against the warehouse's current schemas; on any other version it checks
  the tables for drift and never changes the version's contract. Publishing a version is `PUT …/versions/{versionId}` when the caller names it, or `POST …/versions`
  from the recorded source or a new one. A host places a version on this server with the same idempotent `PUT`, sent
  again after a restart or an eviction, and `:unload` drops it, which changes no record. Memory state is `VersionStatus.status`,
  never a field of `Version`.
- **Which reads load.** `/status`, a version's `status`, the versions list, the version record, `:unload` and
  `…/index` never load a version that is not loaded. Every other content read loads it on demand (a hydrate when the
  compiled-model store has it), as each such operation's description says; read `VersionStatus.status` first to know
  what a read will cost. A version that cannot load (its models no longer compile, or its stored content cannot be
  read) answers 424 `VERSION_LOAD_FAILED` with `details.problems` on every operation that loads it, the version `PUT` and a run
  included, and its status reads `failed`; the next such operation tries the load again. `:reload` is the exception: where it compiles, a
  compile that fails is its 400 `COMPILE_ERROR`, and the version keeps serving its last good compile, its status
  `stale` with `error` set. `:unload` and `:reload` each answer the version's `VersionStatus`, whose
  `warnings` are the load's non-fatal findings. A version loads whole, and a `{path}` that names no file answers 404
  `NOT_FOUND` on every operation. A derived state (`BuildPlan.status`, `DiscoveryIndex.status`,
  `DataFile.rowCountStatus`, `VersionStatus.status`) is one of `not_started`, `in_progress`, `ready` and `failed`, and
  a 200 that reports an unsettled one carries `Retry-After`.
- **State changes are fields.** `PATCH …/versions/{versionId}` with `archived` or `pinned`, or with a host's write-only `serving` alone;
  `PATCH …/packages/{packageName}` with `latestVersionId`; `PATCH …/runs/{runId}` with `status: "cancelled"`. What is
  not a field of a record is an action, `POST` with a `:verb` suffix on the resource it acts on (`:unload`,
  `:reload`, `:query`, `:compile`, `:run-sql`), so an action can never collide with a child's name. An unsaved
  connection is tested with `?dryRun=true` on create or update.
- **One mutation shape.** `PATCH` is JSON merge-patch: present fields are set, `null` unsets, absent fields are
  untouched, lists replace. A merge-patch body, its nested objects included, is not checked against the schema's
  `required`, and its `null` clears an optional field although no schema spells `null`. An orchestrator pushes an
  environment's desired state as a `PATCH` whose `connections` list replaces the stored one, each entry merging into its
  stored one by `name` as `update-connection` does, so withheld credentials are kept. A version's `serving` is the exception: it is replaced whole, never merged. `PUT` is used only by the report write, which replaces a file, and by the version `PUT`, which publishes or places one version, idempotently. `POST` on a collection answers
  201 with the resource and a `Location`; `DELETE` answers 204. A create or a write takes its own resource's writable
  fields; an action that takes input (`:query`, `:compile`, `:run-sql`) takes an `…Request` body, since it creates no
  resource, and `:reload` and `:unload` take none.
- **Concurrency.** Every mutable resource but a report carries a `revision`, returned as `ETag` on reads. Every `PATCH`
  and `DELETE` accepts `If-Match` and answers 412 `REVISION_MISMATCH` (with `details.currentRevision`) when the resource
  has moved on. A report is revisioned by its `contentHash`, which is the report write's precondition in place of
  `If-Match`; a stale one answers 409 `CONTENT_CHANGED` with `details.currentContentHash`.
- **Field behavior.** A `readOnly` field is set by the server; a request that sends one is refused (400
  `INVALID_REQUEST`, `details.field`), so a read-modify-write strips the `readOnly` fields first. They are `resource`,
  `revision`, timestamps, and every run field but `versionId`, `trigger`, `callerRunId`, `options`,
  `buildInstructions` and `status`. A field set on create is writable on create and never changes after (`x-immutable`): a
  `name`, a package's and a version's `location`, a destination's `destinationSchema`, and a run's `versionId`,
  `trigger`, `callerRunId`, `options` and `buildInstructions`. A write that sends an `x-immutable` field with a different
  value answers 400 `INVALID_REQUEST` naming it; the same value is accepted. A field with a
  `default` need not be sent on create. A run's `status` is the one field a client changes later, and only by `PATCH`: a create that sends it answers 400. One field is both set
  by the server and sent back: a report's `contentHash`. An object schema no request can carry is `readOnly` as a whole.
- **One schema per resource.** A write body is the resource itself, one schema for reading and writing it. `required`
  names only what a client sends: a server-set field and a field with a `default` are never in it, though every read
  carries both, and a write-only field is never in it either (a field a create needs says "Required on create."). So
  typescript-axios, openapi-python-client and openapi-typescript all type requests and responses from the one schema. A
  `PATCH` body is a JSON merge-patch of the resource: any subset of its writable fields, `null` clearing an optional
  one; no schema spells `null`, since a read never returns it.
- **Cross-field rules** (a connection's `type` selecting its block, a block's `authMethod` selecting its credentials, a
  table address's exactly-one, a query's two shapes, a compile's per-scope fields) are prose in the schema and checked by
  the server, which answers 400 `INVALID_REQUEST` naming the field; the spec has no `oneOf` or discriminator.
- **Idempotent creates.** Every `POST` that creates or starts something (an environment, a connection, a package, a
  version, a run), and the report write, accepts an `Idempotency-Key` header: a retry with the same key and body within
  24 hours answers with the first response and does nothing again, and the same key with a different body answers 409
  `IDEMPOTENCY_KEY_REUSED`. A key is remembered by the server that answered it; a `revision` is the catalog's; a version
  id is never reused, even after a delete.
- **Guarded deletes.** A delete that would delete other resources with it (an environment's packages, connections and
  destinations, a package's versions) requires `?force=true`, and answers 409 `RESOURCE_NOT_EMPTY` without it.
- **Field names.** camelCase. A reference is `xName` or `xPath`; a file's path is `path` and its text `content`, while
  Malloy text that is not a file (a compile check's or a query's) is `source` or `query`. A hash is `…Hash` of what it
  hashes (a file's `contentHash`); a count ends in `Count` and a size in `Bytes`; a boolean has no `is` prefix. One word,
  one meaning: `origin` is provenance, `kind` is what a thing is (a persisted source's `materialize`, `view`, `query` or `rollup`),
  `live` is the pseudo-version and, as a serving value, an answer read from the source warehouse rather than a stored
  table (`Freshness.fallback`, a query path's `live`), a version other than `live` is a stored version, a source discovery shows is exposed, and `manifest` is only a
  run's; a report's structure is its `layout`. A connection's own settings keep
  their warehouse's words.
- **Timestamps.** Every timestamp is an RFC 3339 `date-time` in UTC, read-only, and absent until it has a value, never
  `null`. An event's time ends in `At` (`createdAt`, `startedAt`, `failedAt`); the moment some data reflects ends in
  `AsOf` (`dataAsOf`, `schemaAsOf`). Every stored resource, one with a `revision`, carries `createdAt` and `updatedAt`.
  Durations are integers whose name carries the unit (`elapsedMs`, `windowSeconds`).
- **Resource paths.** Every resource a `GET` reads carries `resource`, its canonical path relative to the API's base: no
  leading slash, and the resolved version id in place of `latest`
  (`environments/acme/packages/sales/versions/1.4.0/models/orders.malloy`). The exceptions are `/status`, a snapshot of
  the server, list envelopes, and an object embedded in another that has no read of its own (a workflow's own skill). A
  list item carries it when its item has a `GET` of its own, so a data app, whose page is served outside the API,
  carries none. Relative, so it stays right behind a gateway that serves the API under another prefix, and
  percent-encoded per segment; a link and a stable key, never parsed. A create's `Location` is a relative reference
  resolved against the request URI (`connections/wh` on `POST …/environments/acme/connections`).
- **Schema names.** A resource read two ways is `X` from its own `GET` and `XSummary` in its list, and its list is
  `XList` (`Model` and `ModelSummary`, `Report` and `ReportSummary`); nothing else is named `…Summary`.
- **Conditional reads.** Every read but `/status` answers with an `ETag` and takes `If-None-Match`, answering 304 with no
  body when nothing changed. `Cache-Control` is `no-store` on `/status` and, on every other read, `private, no-cache`, because a live package's compiled model can change with `:reload`, and what a version refuses for drift can change at any check, and a
  read through `latest` or `live` can resolve differently next time.
- **Back-pressure.** Every operation but `/status` may answer 429 `RATE_LIMITED`; 429 and 503 carry `Retry-After` in
  seconds, except a 503 `CONNECTION_UNRECOVERABLE`, which has none. `/status` is never rate-limited and never answers 503, because it is the orchestrator's heartbeat: it reports
  `initializing` and `draining` in its body.
- **Request ids.** The server takes the caller's `X-Request-Id`, else the trace id of a W3C `traceparent`, else makes
  one; every response carries it as `X-Request-Id`, and every error body repeats it as `requestId`.
- **Enum values.** Lowercase snake_case, except a `reason`, which is always a code from a closed list in UPPER_SNAKE (an
  error's, an index's, a refused source's; free text is a `message`), a warning's or problem's `code`, a stable
  kebab-case name of the check that made the finding (`render-tag`, `report-layout-unknown`; the set is open), a value
  that echoes a setting's own value (`versionPromotion: on-publish`), values that name a response field
  (`include: ["malloyResult"]`), and values that echo another vocabulary (a setting's value, Postgres's `sslmode`).
- **Lists.** Every list is `{items, nextCursor}`, paged with `limit` (default 100, at most 1000) and `after`, in a stable
  order its operation states: by name or path ascending, except versions and runs, newest first, and a connection's
  schemas and tables, in the warehouse's order. `/status` is the one unpaged snapshot, narrowable with
  `?environmentName=`.
- **Typed responses.** A query answers `{rows, columns, metadata}`: `columns` lists each column's name and Malloy type in
  order, each value is encoded as `QueryResult` states once per type (a `timestamp` in ISO 8601 with no offset, a
  `timestamptz` in RFC 3339 with its offset), and `metadata.versionId` names the version that
  answered. Malloy's full result, with render metadata, comes only with `include: ["malloyResult"]`, and the SQL that
  ran only with `include: ["sql"]`. Nothing is a JSON string inside JSON, and a client must not rely on the order of
  `rows` and `metadata` in a body.
- **Errors.** Every error is `{status, reason, message, requestId, details?}`. Branch on `status` and `reason`, never on
  `message`; treat a reason you do not know as the status's generic case. Each operation's error responses list the
  reasons it answers. `details` is a plain object whose shape the `reason` names, for the reasons a client acts on
  (`COMPILE_ERROR` and `VERSION_LOAD_FAILED`: `problems`; `REVISION_MISMATCH`: `currentRevision`;
  `INVALID_TRANSITION`: `currentStatus`; `INVALID_REQUEST`, and a `CONFLICT` over one field: `field`;
  `RESULT_TOO_LARGE`: `capType`; `CONTENT_CHANGED`: `currentContentHash`, absent when the file is gone). An error inside a successful
  response is an `EmbeddedError` (`message`, and a `reason` from that use's own list); every diagnostic, a compile
  problem, a load warning or a render log message, is a `Problem`, located by `modelPath` and a 0-based `range`.
- **Dry runs.** `?dryRun=true` runs every check and stores nothing, and answers 200 with no `Location`, ignoring
  `Idempotency-Key`: a connection's answers its test result (`ok: false` on any failure), a publish's the version it
  would make (a `Version` with no `resource`, `revision` or timestamps, and no `ETag`), an environment's the environment the write would leave, after the write's checks (a value the store cannot save fails only on the write), with no `ETag`.
- **Booleans** are JSON `true`/`false` in bodies and `true`/`false` in query strings; anything else is 400
  `INVALID_REQUEST`.
- **Status codes.** No operation answers 401; a gateway may answer 401 or 403 before a request reaches Publisher, in its
  own body shape. Each operation declares only the codes its shape can produce: 404 when it names a resource; 409 on
  writes and on `:reload` and `:unload`; 412 when it takes `If-Match`; 413 when it takes a body
  (`PAYLOAD_TOO_LARGE`), or for a query or SQL result over a cap (`RESULT_TOO_LARGE`); 403 on a resource write under
  `resources.readOnly` (`READ_ONLY`) and on an `#(authorize)` gate (`ACCESS_DENIED`); 403 on a query or SQL whose read storage refused (`STORAGE_ACCESS_DENIED`, `PATH_ACCESS_DENIED`); 410 `VERSION_ARCHIVED` when it uses
  an archived version's content (a content read, an action on it, the report write, a run, or `latestVersionId`'s
  target), never on that version's record, its status, its `PATCH`, `DELETE` or `:unload`, or the index; and 424, 502 and 504 when it loads a version or reaches a warehouse. 400 is your request or your Malloy; 424
  is something the operation depends on (your connection: `CONNECTION_AUTH_FAILED`, `CONNECTION_SECRET_UNREADABLE`, `CONNECTION_NOT_FOUND`; a package location that cannot be fetched, missing or refusing its
  credentials: `PACKAGE_FETCH_FAILED`; or the version itself, which cannot load: `VERSION_LOAD_FAILED`), and
  retrying fails the same way; 502 is the database (`CONNECTION_FAILED`) or a package location's unreachable host
  (`PACKAGE_FETCH_FAILED`);
  504 is the database not answering in time (`GATEWAY_TIMEOUT`).

## Key endpoints

Each row names its operations by `operationId`, which the generated clients use.

| Method & path | Does |
| --- | --- |
| `GET /status` | `get-status`: `status`, `serverVersion`, `hostname`, `bootId`, `readOnly`, `versionPromotion`, `loadErrors` (with `stale` for a version serving a model older than its content), and per environment its connections and destinations by `name`, `type`, `fingerprint` and `configStamp` (never their configuration) and every version this server holds with its `VersionStatus`. Loads nothing; `no-store`; never rate-limited. |
| `GET /environments`, `POST /environments` | `list-environments`, `create-environment`. `PATCH /environments/{environmentName}` (`update-environment`) merges: its `connections` and `destinations` lists each replace whole, and each entry merges into its stored one by `name` as `update-connection` does (an entry that is exactly `{name}` keeps the stored one whole, `configStamp` included), so a push need not resend withheld credentials. `DELETE` removes it and everything in it (`?force=true`). `?dryRun=true` on create or update runs the write's checks and stores nothing, answering 200 with the environment the write would leave; a body that carries `syncs`, which it does not check, is a 400. |
| `GET …/connections`, `POST`, `GET …/connections/{connectionName}`, `PATCH`, `DELETE` | `list-connections`, `create-connection`, `get-connection`, `update-connection`, `delete-connection`. A connection's settings are a block named by its `type` (`"type": "postgres", "postgres": {…}`); a block refuses a field it does not define with 400 naming it. Credentials are write-only and listed in `withheldFields`. `?dryRun=true` on create or update tests without storing, answering 200 with a `ConnectionTestResult`. Destinations are the environment's `destinations` list, not connections. |
| `GET …/connections/{connectionName}/schemas`, `…/schemas/{schemaName}/tables`, `…/tables/{tableName}`, `POST …/connections/{connectionName}:run-sql` | `list-schemas`, `list-tables`, `get-table`, `run-sql`. Browse what a connection can read; run or describe SQL. The same routes exist under a version for its `duckdb` sandbox (`…-in-version`), beside `list-connections-in-version` and `get-connection-in-version`, which list and read that sandbox. A missing schema or table is 404 `TABLE_NOT_FOUND`. SQL runs no `#(authorize)` or `#(access_filter)` gate, so a deployment that gates a package keeps `run-sql` and `run-sql-in-version` from that package's callers at its gateway. |
| `GET …/packages`, `POST …/packages` | `list-packages`, `create-package`. List the records; create a record with its `location` (no `latestVersionId`: 400). Every version, the first included, is `POST …/versions`. |
| `GET …/packages/{packageName}`, `PATCH`, `DELETE` | `get-package`, `update-package`, `delete-package`. `PATCH` sets `description` and `latestVersionId` (send `If-Match` to make the move a compare-and-swap; moving it back is undo). `location` moves only with a publish from a new location. Scope and schedule come from a version's `publisher.json` (`materialization`). |
| `GET …/versions`, `GET …/versions/{versionId}`, `PATCH`, `DELETE` | `list-versions`, `get-version`, `update-version`, `delete-version`. The package's versions, newest first (`?archived=` narrows); one version (`live` has no record: 404); its lifecycle fields (`archived`, `pinned`), and a host's rebind, `serving` alone at a newer `servingGeneration` (409 `SERVING_GENERATION_STALE` for an older one; 404 for a version this server does not hold); delete for good. |
| `PUT …/versions/{versionId}` | `put-version`: publish or place this version, idempotently. An author's publish sends no `serving` and is strict; a host's placement sends `?strict=false` and `serving`. A version this server holds is never fetched again, and is loaded if it is not loaded; the `PUT` never rebinds (409 `SERVING_GENERATION_AHEAD`). 201 when it made the version, 200 when the server already held it, 424 `VERSION_LOAD_FAILED` when it cannot load. |
| `GET …/versions/{versionId}/contract` | `get-version-contract`: the input contract this server holds for the version, for a host. Loads nothing. |
| `POST …/versions` | `publish-version`: fetch the package location and publish the version its `publisher.json` declares, or `<parent>+republish.N` (`origin: republish`) when that version exists with other content. From a new location (the body's `location`), which becomes the package's recorded one, or with no body from the recorded one; a location that cannot be fetched answers `PACKAGE_FETCH_FAILED` (424, or 502 when its host is unreachable). 201 with the version it made; 200 with the current version when nothing changed. `?dryRun=true` always answers 200, with the `Version` it would make (no `resource`, `revision` or timestamps) and no `ETag`; a `publisher.json` with no `version` is 400 `PACKAGE_VERSION_MISSING`; `?profile=light` defers what a draft does not need (the build plan, report lint, the discovery index, data-file row counts) to its first read. |
| `GET …/versions/{versionId}/status` | `get-version-status`: the `VersionStatus` of one version, with the fields `/status` leaves out (`loadId`, `contentHash`, `bindings`, `warnings`). Loads nothing. |
| `POST …/versions/{versionId}:unload` | `unload-version`: drain the version's queries and unload it from this server (409 `VERSION_BUILDING` while a run builds it); answers the `VersionStatus`. Changes no record. The next content read or the version `PUT` loads it again. |
| `POST …/versions/{versionId}:reload` | `reload-version`: a live package's edit loop, which recompiles its files against current warehouse schemas; on a stored version, a drift check that never changes its contract (whether it also retries a failed build plan or index is open, for the API review). Waits for the result. Makes no version and changes no record. Answers the `VersionStatus` (on `live`, the receipt that the edit is served: `contentHash`, `loadId`, `warnings`), with no `ETag`; a failed compile is 400 `COMPILE_ERROR`. |
| `GET …/versions/{versionId}/models`, `GET …/models/{path}` | `list-models`, `get-model`: model files (`?include=sources` adds each model's sources, with `Source.exported`); one model's sources, views and givens (`?include=content,modelInfo,sourceInfos` for the larger parts). |
| `POST …/versions/{versionId}/models/{path}:query` | `query-model`: run a query. See [request shapes](#query-request-shapes). |
| `POST …/versions/{versionId}/models/{path}:compile` | `compile-model`: compile-check Malloy text at `append`, `file` or `package` scope. Answers `problems` and the `versionId` compiled against; the compile failed exactly when a problem has `severity` `error`. |
| `GET …/versions/{versionId}/reports`, `…/reports/{path}` | `list-reports`, `get-report`: reports by `path` and `layout` (`?layout=` narrows); one report, with its tiles, givens and layout (`?include=content` for its text). Run a `query` tile's `query` through `…/models/{path}:query`, prefixed with `run:`; a `text` tile runs nothing. |
| `PUT …/versions/{versionId}/reports/{path}` | `write-report`, the builder's save. The body is a `Report` with only `content` and `contentHash` as read; a server-set field answers 400. Without `contentHash` it creates the file (201; 409 `FILE_EXISTS`); with it, it replaces the file (200; 409 `CONTENT_CHANGED` when the file no longer hashes to it). On a stored version it makes version `<root>+edit.N`, `N` counted against the root semantic version (`1.4.0+edit.4`), and moves `latestVersionId` unless `versionPromotion` is `explicit`; on a live package it writes through to the author's directory. Identical `content` answers 200 and makes no version, so a retry is safe; takes `Idempotency-Key`. Only the tip of the edit chain from `latest` can be written, with the compare-and-swap on that tip (409 `VERSION_NOT_LATEST`); the checks run 410, the content-equal no-op, `FILE_EXISTS`, `CONTENT_CHANGED`, `VERSION_NOT_LATEST`; `index.malloy`, `public/`, a non-report and a `readOnly` report answer 409 `FILE_NOT_WRITABLE`. Answers the `Report`. |
| `GET …/versions/{versionId}/data-apps` | `list-data-apps`: the catalog of HTML data apps, each with the `url` its page is served at. Pages and the files they load are served outside the API, at `/environments/{environmentName}/packages/{packageName}/versions/{versionId}/public/{path}` (immutable under a stored version id; `private, no-cache` through `latest` or `live`, whose files change), with v0's `/environments/{environmentName}/packages/{packageName}/{path}` as the latest version's short form. |
| `GET …/versions/{versionId}/data-files` | `list-data-files`: embedded data files and their schemas (`rowCountStatus` is `not_started` or `in_progress` after a `profile=light` publish, until the count this read starts finishes). |
| `GET …/versions/{versionId}/skill-sets`, `…/skill-sets/{skillSetName}`, `…/skill-sets/{skillSetName}/skills/{path}`, `…/workflows`, `…/workflows/{workflowName}`, `…/skills`, `…/skills/{skillName}` | `list-skill-sets`, `get-skill-set`, `get-skill-set-file`, `list-workflows`, `get-workflow`, `list-skills`, `get-skill`: the skill sets the version declares, each served whole (one file of a set is a `<skill>/<file>` path, the one per-file route), the workflows it declares, each embedding its sets, and the skills in force for the version (`origin`: `bundled`, `package` or `skill-set`); a skill's `SKILL.md` text comes on both reads as written, its files listed as `{path, digest, size}` and their content with `?include=files`. Adopt a workflow only when the user names it. |
| `GET …/versions/{versionId}/entities`, `…/classification`, `…/index` | `list-entities`, `get-classification`, `get-discovery-index`: what each model declares for an indexer; the classification summary; the discovery index's `status` (`not_started`, `in_progress`, `ready`, `failed`) and the version it is for. |
| `GET …/versions/{versionId}/build-plan` | `get-build-plan`: the build plan (`status`: `not_started`, `in_progress`, `ready`, `failed`). What the version serves per source is `bindings` on its `…/status`. |
| `GET …/packages/{packageName}/runs`, `POST`, `GET …/runs/{runId}`, `PATCH`, `DELETE` | `list-runs`, `create-run`, `get-run`, `update-run`, `delete-run`: materialization runs (`status`, `trigger`, `mode`, `scope`; `?status=` and `?callerRunId=` narrow); start one for a `versionId` (auto, or orchestrated with `buildInstructions` and a concrete `versionId`; `trigger` and a package-unique `callerRunId` set on create); cancel with `{"status": "cancelled"}`; delete a settled run's record, which drops no table (409 `RUN_BOUND` while a version's binding names it). |
| `DELETE …/packages/{packageName}/tables/{tableId}` | `drop-table`: drop a table a run of the package built and no version serves, in a connection or a destination, by its `tableId`. 204, or 404 `TABLE_NOT_FOUND`; 409 `RUN_ACTIVE`, `TABLE_IN_USE`, `TABLE_OWNED_ELSEWHERE` (naming no holder) or `TABLE_OWNERSHIP_UNVERIFIED`. Allow it only to the operator that owns the package's materialization lifecycle. |
| `GET …/runs/{runId}/manifest` | `get-run-manifest`: what a run produced: one entry per `sourceEntityId`, each naming its table (`tableId`, and `tableName` in the warehouse, with its `connectionName` or `destinationName`), and the sources that failed. |

Example — run a query against the bundled `storefront` package's latest version:

```bash
curl -s -X POST \
  http://localhost:4000/api/v1/environments/examples/packages/storefront/versions/latest/models/storefront.malloy:query \
  -H 'content-type: application/json' \
  -d '{"query":"run: order_items -> by_category"}' | jq .rows
```

### Query request shapes

The body, a `QueryRequest`, takes one of two shapes: `query` alone (ad-hoc Malloy, compiled in the model's context), or
`queryName` without `query` (a view when `sourceName` is set, a model-level named query when it is not). Names are
names, not Malloy code: send one name per field, bare, exactly as the model's `sources` listing returns it. Anything
richer goes in `query`. `givens` ride on either shape to supply [runtime parameters](givens.md); and `rowLimit` (at least 1) caps the
rows: the smaller of it and the query's own `limit:` wins, and a value over the server's cap is reduced to the cap.
Every query is `interactive` work; a caller does not set its class.

The response is a `QueryResult`, `{rows, columns, metadata}`: plain row objects, their ordered `columns` with each
one's Malloy type, and `metadata` with `versionId` (the version
that answered, `latest` resolved), `rowLimit`, `rowLimitSource`, `rowLimitHit`, `elapsedMs`, `path`,
`scannedBytes`, `queryCorrelationId` and `renderLogs`. Add `"include": ["malloyResult"]` for the full Malloy result,
with render metadata, that the renderer consumes, or `["sql"]` for the SQL that ran.

`metadata.path` is the path report: what answered the query and why. `servedBy` names the table that answered, its
`kind` (`source`, `view`, `query`, `rollup` or `extract`) and its `dataAsOf`, or `kind: live`. `considered` lists every materialized table the router tried, in order, each `used`
or `skipped` with a `reason` from a closed list (`NOT_BUILT`, `REFUSED`, `UNREACHABLE`,
`CONNECTION_CANNOT_HOLD_TABLE`, `MATERIALIZATION_OFF`, `SERVED_COPY`, `INCOMPATIBLE`, `CONTRACT_MISSING`,
`OPTED_OUT`, `MISSING_FIELD`, `SHAPE_MISMATCH`, `ROW_LEVEL_GATE`, `GRAIN_TOO_COARSE`, `TIME_ZONE`, `COUNT_SEMANTICS`,
`COMPARISON_SEMANTICS`, `STALE`, `READ_FAILED`), the same values v0's path report gives. `notConsidered` names nearby tables
the router does not try for this query (a sibling's, or one on a source extending it), nearest first. `joins` says
how each join resolved (`inline`, `table` or `live`), and `warnings` carries the publish warnings on the
annotations the query touched. `query` is the query's shape as routing reads it. It replaces v0's `servedFrom`,
which said where an answer came from but never why.

A query that fails says whose problem it is. Branch on `reason`:

- **400** `COMPILE_ERROR`: your Malloy; `details.problems` carries the compiler's diagnostics. Fix what they name.
- **400** `INVALID_REQUEST` with `details.field: givens.<name>`: a given the query reads is missing or does not parse
  as its type. A given a gate reads answers 403 `ACCESS_DENIED` instead, so the answer does not reveal the gate.
- **400** `QUERY_REJECTED`: the database refused the statement. Fix what the message names.
- **404** `TABLE_NOT_FOUND`: the database lacks a table the model reads.
- **413** `RESULT_TOO_LARGE`: the result passed a cap (`details.capType`: `rows`, `bytes` or `unserializable`).
  Narrow the query or lower `rowLimit`; resending it fails the same way.
- **403** `ACCESS_DENIED`: a gate (`#(authorize)` or `#(access_filter)`) refused this caller; supply the givens it reads (`Source.gates`).
- **403** `STORAGE_ACCESS_DENIED`: the database ran the query, and storage the environment configures (a DuckLake
  data path) refused its read. The query and the model are fine; do not retry until the database's storage
  credentials are fixed.
- **403** `PATH_ACCESS_DENIED`: a path the query itself reads refused access. Check the path the query reads, or its
  grant. Neither storage reason names a storage path in the body; the server log has it, and any other 4xx that
  carries the database's text has its URLs replaced with `<storage path>`.
- **410** `VERSION_ARCHIVED`: the version is archived; query another, or restore it with `PATCH` `{"archived": false}`.
- **424** `CONNECTION_AUTH_FAILED`, `CONNECTION_SECRET_UNREADABLE` or `CONNECTION_NOT_FOUND`: the connection is misconfigured; the query never ran. Do
  not rewrite it or retry until the connection is fixed.
- **424** `VERSION_LOAD_FAILED`: the version itself cannot load (`details.problems` says why); the query never ran.
  Query another version, or fix the cause and `:reload` or publish.
- **502** `CONNECTION_FAILED`: the database could not be reached; the query never ran. Retry once, then report it.
- **504** `GATEWAY_TIMEOUT`: the database did not answer in time.

## Vocabulary

The spec's nouns are the vocabulary, and the Console and the docs follow them:

| Noun             | Means                                                                                                   |
| ---------------- | ------------------------------------------------------------------------------------------------------- |
| environment      | a namespace for packages and connections                                                                |
| connection       | a warehouse handle the models read                                                                      |
| destination      | where extract builds write; set on the environment, never named by a model                              |
| package          | a record with pointers; its content is a version                                                        |
| version          | an immutable snapshot of a package's content; `latest` is the package's pointer to one of them          |
| stored version   | any version but `live`, the pseudo-version a live (watched) package serves                              |
| model            | a `.malloy` file; compiled, it yields sources, views, named queries and givens                          |
| report           | a `.malloy` file with an `## artifact` tag, `layout` grid or linear                                     |
| data app         | an HTML page under `public/`                                                                            |
| data file        | a CSV, Parquet, JSON or Excel file embedded in a version                                                |
| workflow, skill  | what a package declares for agents: instructions and skill sets; the guides in force for it             |
| run              | one attempt to build a slot's persisted sources; "materialization" is the feature's name                |
| slot             | what one run at a time may build: the package under `scope: package`, one version under `scope: version` |
| manifest entry   | what a run produced for one source; `tableId` names the physical table                                  |
| binding          | what a version serves for one source right now                                                          |
| table            | a warehouse table, browsed under a connection; a built one is identified by its manifest entry's `tableId` and named by its `tableName` |
| warehouse        | the source's own database; a query whose `path.servedBy.kind` is `live` read no materialized table      |
| given            | a runtime parameter a model declares; reports render the ones their tiles read as filter controls       |
| index            | the discovery index `get_context` ranks against                                                         |
| stale            | a version serving a model older than its content because the newer content failed to compile           |

v0 names a few of these differently. A source's `materialization` says what a stored source is as `origin` on v0 and as `kind` here (`materialize` or `extract`), by the rule that `origin` is provenance and `kind` what a thing is; its other fields, and `AnnotatedField`, `IndexPolicy`, `FieldRollup` and `ExtractInto`, are the same on both.

## API explorer (planned)

Once v1 ships, the running server will host the interactive **Swagger UI** and both OpenAPI 3.1 specs. Today it serves
only v0's, at `/api-doc.yaml`, and `/api-doc.v0.yaml` does not exist yet.

| URL                                       | What                                                      |
| ----------------------------------------- | --------------------------------------------------------- |
| **http://localhost:4000/api-doc.html**    | Interactive explorer over the v1 spec.                    |
| **http://localhost:4000/api-doc.yaml**    | The v1 OpenAPI spec (feed it to codegen or Postman).      |
| **http://localhost:4000/api-doc.v0.yaml** | The deprecated v0 spec, for clients that have not moved.  |

Without a running server, the planned v1 spec is at
`https://raw.githubusercontent.com/malloydata/publisher/main/api-doc.v1.yaml`. The v0 spec is `api-doc.yaml` in the
repository until v1 ships and it is renamed `api-doc.v0.yaml`, which the server will serve as `/api-doc.v0.yaml`.

## Generated clients

Once v1 ships, its spec drives the TypeScript client the SDK and CLI use and a generated Python client
(not in this repository yet). Regenerate them from `api-doc.v1.yaml` after any spec change —
see [CONTRIBUTING.md](../CONTRIBUTING.md).
