<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# API overview

> What this is: the shape of Publisher's programmatic surfaces — the resource hierarchy, the REST and
> MCP APIs, and where to find the live, interactive API explorer. For connecting an AI agent, see
> [ai-agents.md](ai-agents.md); for the Console, see [console.md](console.md).
> The planned `/api/v1`, which no release serves yet, is described in [api-v1-overview.md](api-v1-overview.md).

## Two surfaces

| Surface      | Port                         | For                                                                                                                                                                                             |
| ------------ | ---------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **REST API** | `4000` (base path `/api/v0`) | Applications, reports, scripts, and unattended agents: list content, compile models, run queries. See the [REST loop](ai-agents.md#unattended-and-one-shot-agents-the-rest-loop).               |
| **MCP API**  | `4040` (`/mcp`)              | AI agents in interactive sessions: discovery, query, and authoring over the [Model Context Protocol](https://modelcontextprotocol.io), via the MCP tools. See [ai-agents.md](ai-agents.md).      |

Both are read-through onto the same resource hierarchy. Neither surface authenticates callers —
put the server behind your own gateway before exposing it beyond localhost.

## Resource hierarchy

```
/api/v0
└── /environments/{env}
    ├── /packages/{pkg}
    │   ├── /models/{path}              a .malloy model
    │   │   ├── /query                  POST — run a Malloy query
    │   │   └── /compile                POST — compile to SQL / metadata
    │   ├── /reports                    GET, every report in the package (an `## artifact` .malloy, anywhere)
    │   │   └── /{path}                 GET, one report's manifest
    │   ├── /data-apps                  in-package HTML data apps
    │   ├── /skills                     agent skills in force, bundled plus the default skill set's
    │   ├── /skill-sets                 skill sets the package declares in publisher.json
    │   │   └── /{name}                 GET, one set whole; /skills/{path} reads one file
    │   ├── /workflows                  workflows the package declares in publisher.json
    │   │   └── /{name}                 GET, one workflow's resolved definition
    │   ├── /events                     GET, the live-reload SSE stream (held open)
    │   ├── /databases                  the package's embedded data files (e.g. parquet)
    │   └── /materializations           persisted-source builds
    └── /connections/{name}             database connections
```

(`/projects/{env}/…` is accepted as an alias for `/environments/{env}/…`.)

## Key endpoints

| Method & path                                                                                                                      | Does                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| ---------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `GET /api/v0/status`                                                                                                               | Server lifecycle (`operationalState`) and release `version`, plus `loadErrors` for anything configured that did not load, or that is still serving an older model because its most recent reload failed to compile (`stale: true`), `unrecoverable` for each connection, storage destination or package sandbox that answers `503 CONNECTION_UNRECOVERABLE` until a restart (`environment`, `kind`, `name`, and `versionId` for a package loaded as a version; absent when none is), and `emptyReason` when no config was found. Each listed package carries `status: { serving, loading }`: `serving` while a compiled copy answers queries here, `loading` while a load, reinstall or recompile is in progress (both during a reload); a version's entry reports only its own loads, and, when not loaded, why (`notLoadedReason`). `versionsUnread` names where the version list may be incomplete. Add `?includeLoading=true` to also list packages loading for the first time, which cannot serve yet. It answers from what the server already holds: a poll builds no package metadata, reads nothing from the database and never loads a package, so it stays a cheap heartbeat whatever else the server is doing.                                                                                                                                                          |
| `GET /api/v0/environments`                                                                                                         | List environments, each with its packages.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| `GET /api/v0/environments/{env}/packages/{pkg}`                                                                                    | Package metadata (models, `explores`, `warnings`, …). Add `?reload=true` to recompile the package from disk first, the REST form of `reload_package`. How the package is served (`status`, `servedRevision`, `sourceContentSha`, manifest binding) is at `GET …/packages/{pkg}/status`; the other fields that once rode this response (the build plan, the embedding index, the classification summary, the secure givens) are each at their own route, and 0.27.0 removed them, with `PUBLISHER_PACKAGE_INLINE_FIELDS`, from this response.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| `POST /api/v0/environments/{env}/packages`                                                                                         | Register a package at runtime; body `{ "name": "…", "location": "…" }` ([packages.md](packages.md)).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| `GET  …/packages/{pkg}/status`                                                                                                     | How this server holds the package right now, without loading it: `status` (`serving`, `loading`), `servedRevision`, `sourceContentSha`, `manifestBindingStatus`, `manifestEntryCount`, `boundManifestUri`, `boundManifestDigest` (the sha256 of the bound manifest's bytes: with `bound`, what confirms a bind, see [package-versions.md](package-versions.md#confirm-that-a-bind-landed)), `materializationSummary` (one row per materialized item: its state, and whether its queries are answered from its table and why not; the rows `malloy-pub materialize --wait` prints), and `serveVerdicts`, each materialized table's [serve verdict](materialization.md#will-it-serve-the-serve-verdict): the place a table that built but is not served shows as `live`, reason `served_copy`, with `notServedIn` naming each model and its reasons (read it on a `serves` verdict too); for a version, `loaded` and `archived`. `GET /api/v0/status` carries only what a reconcile reads (`status`, the manifest binding with `boundManifestDigest`, which confirms a bind a host sent, and `materializationDigest`, the [materialization summary](materialization.md#the-materialization-summary) as counts and the items not served) for every package at once. |
| `GET  …/packages/{pkg}/entities`                                                                                                   | What each `.malloy` model of the loaded package declares, for an indexer: public fields, per-source facts and access gates, givens (with `secure` and `required`), source schemas, `#(index)` fingerprints, and each `#(index)` dimension's `indexPolicy` (`refresh`, `freshness.window`, `freshness.fallback`, each as its note writes it), present whether or not a fingerprint compiled. By default only the package's surface under the rules of `GET …/models/{path}` (files on the surface, the names each publishes, no locked source); `?includeHiddenFilesAndSources=true` returns every file and source, on a server with `rest.includeHiddenFilesAndSources` on (off, it answers 400). Computed at load, before any manifest is bound. |
| `GET  …/packages/{pkg}/build-plan`                                                                                                 | The load's persist build plan: empty when the package declares no persist source; `409` with `reason` `BUILD_PLAN_UNAVAILABLE` when it could not be derived at load (reload the package to derive it again). |
| `GET  …/packages/{pkg}/embedding-index`                                                                                            | The state of the package's semantic discovery index (`status` `lexical`, `indexing`, `ready` or `error`, with progress); poll it after a load until it settles ([configuration.md](configuration.md#embeddings)). |
| `GET  …/packages/{pkg}/classification`                                                                                             | For each published entry point, the classes its `#(carries)` declares and how many of its fields carry each ([classification.md](classification.md#the-classification-summary)). |
| `GET  …/packages/{pkg}/models/{path}`                                                                                              | A model's compiled metadata (sources, views, givens), limited to the names the file publishes, plus `sourceText`, the file's Malloy verbatim. Each source also carries what Publisher reads from its annotations, so a client need not parse them: `materialization` (`origin` `persist`, `materialize` or `extract`, and `refresh` `full` or `incremental`), how `…/build-plan` stores the source, read from the entry of the file that declares it (an imported source included) and absent when the plan stores no table for it, or while the plan is unavailable. It is planned storage: a table not built yet, or stale with a live fallback, answers live; the serve verdict on `…/packages/{pkg}/status` (`serves`, `servePath`) says what answers. And `annotatedFields`, each `#(index)` dimension's `indexPolicy` (`refresh`, `freshness.window`, `freshness.fallback`), a joined one by its join-qualified path, and each measure's `rollups` (`grain`), from the plan's rollup entries. `404` for a file off the package's surface. `sourceText` is left out when the text names a source the file does not publish, unless `?includeHiddenFilesAndSources=true` (accepted only with `rest.includeHiddenFilesAndSources` on, otherwise 400); a report's text is always returned. `imports` lists the files the model imports directly, by their paths in the package. `?include=` names the larger parts to build: `content` (`sourceText`), `modelInfo` and `sourceInfos`, comma-separated, or none (`include=`); with it, nothing else large is built, and the full `modelDef` the server otherwise returns (outside the spec, most of a large model's read) is not. Without it, every part and `modelDef` come back, as they always have. Every answer carries a weak `ETag` and `Cache-Control: private, no-cache`; a request whose `If-None-Match` names the current `ETag` is answered 304 with no body (the server still builds the response to compare, so a 304 saves the transfer).                                                                                                                                                                                                                                                                                                                                                                                           |
| `POST …/packages/{pkg}/models/{path}/query`                                                                                        | Run a Malloy query; see [request shapes](#query-request-shapes) below.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| `POST …/packages/{pkg}/models/{path}/compile`                                                                                      | Compile Malloy to SQL / metadata.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| `PUT …/packages/{pkg}/models/{path}`                                                                                               | Write a report into the package and reload it, the builder's save. **Create** (no `expectedHash`) at any `.malloy` path that does not exist yet, outside `public/` and never at the root `index.malloy`, with text that carries an artifact tag; missing directories are created. **Replace** (with `expectedHash`, the sha256 of the text you read) only a file the package serves as an editable report, so it never overwrites a model, an untagged file, a `.malloynb` or `index.malloy`. Compile-first, atomic, restored on a failed reload; `409` when the file changed since it was read, or when a create finds a file already there. Two reports may share a basename. Gated by `frozenConfig`. See [reports.md](reports.md#the-write-path). |
| `GET  …/packages/{pkg}/reports`                                                                                                    | List every report in the package, wherever it lives: `path`, `name` (a display label), `layout` (`grid` or `linear`), `title`, `description`, `editable` (false for a `.malloynb`), and the load `error` for one that does not compile. The `path` is the report's identity.                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| `GET  …/packages/{pkg}/reports/{path}`                                                                                             | One report's manifest: its `layout`, tiles, and the control row derived from the givens its tiles reference (widened to the file's surfaced set when a tile cannot be resolved); for a `.malloynb`, its cells, each code cell with the `runQuery` to send as `query`. There is no run endpoint; run tiles through `…/models/{path}/query` with `givens`. A tile's `query` is an expression: send it as `query`, prefixed `run:`. Every tile has a `kind`: skip the `kind="text"` tiles when running queries, they carry `markdown` and no `query`.                                                                                                                                                                                                                                                             |
| `GET  …/packages/{pkg}/dashboards…`, `…/notebooks…` | **Removed**, with the `…/notebooks/{path}/cells/{index}` cell route. Use `…/reports` and `…/reports/{path}`, and run a tile or a `.malloynb` cell through `…/models/{path}/query`. |
| `GET  …/packages/{pkg}/data-apps`                                                                                                  | List a package's HTML data apps.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| `GET  …/packages/{pkg}/skills`, `…/skills/{name}` | List the agent skills in force for a package (bundled, plus the skills of the package's `default` skill set, which replace a bundled skill of the same name only when its `overrides` lists the name), and fetch one's `SKILL.md` with its `frontmatter` and `files` (`content` is the file as written). A package skill's other files are read at `…/skill-sets/{set}/skills/{skill}/{file}`; a bundled skill's only through `get_skill`. |
| `GET  …/packages/{pkg}/skill-sets`, `…/skill-sets/{name}`, `…/skill-sets/{name}/skills/{path}` | List the skill sets a package declares, fetch one whole (every skill file as written, its listed files, warnings, and `source` with `sourceContentSha`; `?skills=summary` leaves out file text), and read one file by its `<skill>/<file>` path. The REST form of `get_skill_set`. See [packages.md](packages.md#skill-sets-and-workflows). |
| `GET  …/packages/{pkg}/workflows`, `…/workflows/{name}` | List the workflows a package declares in `publisher.json`, and fetch one resolved definition (instructions, each listed skill set whole, warnings, and `source` with `sourceContentSha` and `definitionSha`; `?skills=summary` leaves out file text). The REST form of `get_workflow`; adopt a workflow only when the user names it. See [packages.md](packages.md#skill-sets-and-workflows). |
| `GET  …/packages/{pkg}/events`                                                                                                     | Live-reload SSE stream ([html-data-apps.md](html-data-apps.md#live-reload)). Held open by design.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| `GET  …/packages/{pkg}/versions/{versionId}/contract` | The input contract this server holds for a published version, in both forms (`contractsMalloy`, `schema`), with `origin`: `host` (read now from the `contractLocation` a host recorded for its content) or `captured` (its own capture, stored here, for a version no host owns; a host's version never answers one). A recorded location that holds no contract falls back to that stored capture, and a load that meets it compiles live (a copy loaded before keeps the contract it loaded); any other failed read is a 500. 404 with no `reason` when it holds none; an unknown version is 404 `VERSION_NOT_FOUND`. Loads, compiles and writes nothing ([inputs](inputs.md#2-contracts)). |
| `GET  …/environments/{env}/connections`                                                                                            | List database connections.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| `GET  …/connections/{conn}/schemas/{schema}/tables/{table}/stats`, and `?include=collations` on the table read | A table's row count, bytes and last modification, and its columns' native types and collations, from the connection's catalog. Metadata only, never a row ([connections.md](connections.md#table-collations-and-stats)). |

Example — run a query against the bundled `storefront` package:

```bash
curl -s -X POST \
  http://localhost:4000/api/v0/environments/examples/packages/storefront/models/storefront.malloy/query \
  -H 'content-type: application/json' \
  -d '{"query":"run: order_items -> by_category"}'
```

### Query request shapes

The query body takes one of two shapes: `query` alone (ad-hoc Malloy, compiled in the model's
context), or `queryName` without `query` (a named view when `sourceName` is set; a model-level
named query when it is not). Any other combination returns a 400. On the named shape, `sourceName`
and `queryName` are names and not Malloy code: send one name per field, bare, exactly as the model
response's `sources` listing returns it — the server quotes it, so a name needing quotes works and
backticks of your own do not. Anything richer than a name goes in `query`.

The response's `result` field is a JSON string, so parse it; with `"compactJson": true` it holds
plain row objects, without it the full Malloy result envelope with type metadata. `givens` rides on
either shape to supply model-declared [runtime parameters](givens.md).

A query that fails tells you whose problem it is. Branch on `reason`, not on the message. A host or router that retries across replicas should read [host-integration.md](host-integration.md#errors-decide-by-status-then-by-reason) first: decide by the status, then refine by `reason`, and treat an unknown or missing `reason` as its status's generic case:

- **400:** the request or the query was rejected. When Malloy rejected the query, `problems` lists
  its diagnostics; when the database ran it and rejected it (a type mismatch, a division by zero),
  the message carries the database's text. Fix what the message names.
- **424 with a connection `reason`:** the connection is misconfigured, so the query never ran. The
  query is fine; do not rewrite it, and do not retry until the connection is fixed.
  - `CONNECTION_AUTH_FAILED`: the database rejected the connection's user, password, key or token.
  - `CONNECTION_NOT_FOUND`: the model names a connection the environment does not have, usually
    one deleted after the package was loaded.
- **403 with `reason: STORAGE_ACCESS_DENIED` or `PATH_ACCESS_DENIED`:** the database ran the query, and the storage holding
  a table's data (a DuckLake data path, an object-store bucket) refused its read. `STORAGE_ACCESS_DENIED`: the path is one the environment configures (a DuckLake data path, a storage destination),
  so the query and the model are fine; do not retry until the database's storage credentials are fixed. `PATH_ACCESS_DENIED`: the path is one the query or the model reads itself; check that path and the caller's grant to it. The query route
  and the raw `sqlQuery` route answer it alike; the body names what you read and never a storage
  path, which is in the server log. Any other 4xx that carries the database's text has its URLs
  replaced with `<storage path>`.
- **409 with `reason: STORED_DATA_MISSING`:** the query read a stored table or an extract whose data
  file is gone from its database's storage (deleted under it, on disk or in an object store). The
  query and the model are fine; do not retry, which fails the same way on every replica: report it,
  and it answers once the table is rebuilt. The body names the source read and no path.
- **502 with `reason: CONNECTION_FAILED`:** the database connection is down: the database could not
  be reached, so the query never ran. The query is fine; retry once, then report it. Without that reason, a 502 is some other
  failure in the database behind the connection.
- **502 with `reason: RESULT_TRUNCATED`:** the database answered with fewer rows than it reported,
  and no row limit cut them. BigQuery returns one results page of about 10 MB and the connector does
  not read the rest, so an answer larger than that is refused rather than served short. Retrying fails
  the same way; select fewer columns, aggregate, or return fewer rows.
- **503 with `reason: CONNECTION_REPLACING` and `Retry-After: 5`:** a fatal DuckDB error invalidated the connection's
  instance and it is being replaced, so the query never ran, or it was in flight when the instance died.
  Retry shortly: the next lookup gets a fresh instance. It is a 503 because the fault is this server's own,
  so a router reruns the query on another replica. A DuckLake catalog lost from its locked instance answers
  the same way, and so do the table and SQL-source routes and a package load.
- **503 with `reason: CONNECTION_UNRECOVERABLE` and no `Retry-After`:** the connection's invalidated DuckDB
  instance could not be closed safely, so this server does not reopen that connection until it restarts or is
  redeployed (or, for a refusal held only while a dead instance drains, until the drain ends). Its other connections are unaffected. A router reruns the query on another replica; retrying here
  fails the same way. `/status` lists the connection under `unrecoverable`, and `/health/liveness?strict=true` answers `503` while it is listed; plain `/health/liveness` does not.
  One case is the exception: a `duckdb` connection whose file still holds the database of a deleted connection of the same
  name, which could not be moved aside after three tries (an open file on Windows, say), answers this 503 with a message
  saying to remove the file and its `.wal` by hand or restart the server, which moves it at startup. That refusal is not
  listed under `unrecoverable`, and `/health/liveness?strict=true` does not fail on it.
- **424 with `reason: CONNECTION_SETUP_CRASHED`:** the connection's own setup (an attached database, its setup SQL,
  a DuckLake attach, a package sandbox's session setup) crashes its DuckDB engine, so the request never ran. The
  message names the connection and the error class (`INTERNAL` or `FATAL`) but not DuckDB's text. It is the connection's
  configuration: a retry fails the same way and a restart reruns the same setup, so a restart helps only when the cause was outside the configuration (a file the setup reads, say), and an edit of that connection clears it (an unrelated edit does
  not). A file connection whose attach crashed also keeps its file refused until a restart: a lookup of the edited
  connection that meets that file answers 503 `CONNECTION_UNRECOVERABLE` and is listed. `/status` does not list it and `/health/liveness?strict=true` does not fail on it.
- **503 with `reason: STORE_UNRECOVERABLE` and `Retry-After: 30`:** the server's own database (`publisher.db`)
  could not be reopened after a fatal error. `/health/liveness` answers `503`, so a supervised server restarts;
  retry after that.
- **503 with `reason: ADMISSION_REFUSED` and a `Retry-After` from 5 to 10 seconds:** this server has no room for the request now:
  its memory limit or its query concurrency or dry-run slots. The request is fine; retry it later, here or on
  another server. A model query (`POST …/models/{path}/query`, and MCP `execute_query`) is checked against
  the memory limit once its environment resolves, before its package or model is looked up, and takes its
  concurrency slot only once its model resolves (0.27.0): at the cap, a malformed request still answers its 400
  and an unknown environment, package or model its 404, and only a request whose model resolves gets this 503. Every 503 carries a `reason`, the drain's below included,
  except `/health/readiness`, a Kubernetes probe: it answers `503 {"status":"DOWN"}` (with `loadErrors` under
  `?strict=true`) and no `reason`, and keeps that shape, except `POSTGRES_STORE_UNREACHABLE` while the
  store's Postgres database (`store.postgresUrl`) cannot be reached, and `MEMORY_STUCK` while the memory
  governor is stuck on memory it cannot release. `/health/liveness` names its `reason`.
- **503 with `reason: CONNECTION_POOL_EXHAUSTED` and `Retry-After: 5`:** every session this server may open to
  one connection's database stayed busy for the whole wait. The message names the connection; the server's other
  connections are unaffected, so a router retries elsewhere without cooling the whole server. A package load
  whose catalog read was refused at once answers it too; one that waited until the load's deadline answers
  `504 PACKAGE_LOAD_TIMEOUT`.
- **503 with `reason: DATABASE_BUSY` and `Retry-After: 5`:** a package load's schema read found one connection's
  database itself out of room (too many connections, out of memory, starting up or shutting down, a statement
  timeout) or lost its session. The message names the connection. Another server meets the same database, so
  wait and retry.
- **503 with `reason: SERVER_DRAINING` and no `Retry-After`:** this server received SIGTERM and its drain
  window has passed, so it answers only `/health*` and `/metrics` until it exits. The request is fine; send it to
  another replica. Before 0.26.0 this body carried no `reason`.
- **429 with `reason: RATE_LIMITED`:** this client passed the opt-in per-client rate limit (the `rateLimit`
  setting). The `RateLimit` header's `reset` parameter is the seconds until this client's one-minute window
  ends; `RateLimit-Policy` is the limit and the window. `/health*`, `/metrics` and `/api/v0/status` are never
  limited. Before 0.26.0 this body carried no `reason`.
- **504 with `reason: PACKAGE_LOAD_TIMEOUT`:** a package load (a publish, a dry run, a reload) did not finish
  within `PUBLISHER_PACKAGE_LOAD_TIMEOUT_MS`, or its compile ran past twice `PUBLISHER_PACKAGE_LOAD_JOB_TIMEOUT_MS`.
  It was cancelled (its git clone or S3 request, its worker job, its Postgres statements; a GCS download is
  only no longer waited on, and a statement on a database other than Postgres runs to its end) and nothing was committed, save what the message names (a same-version publish's new manifest location, or the input contract a published version's first load captured and stored before the deadline passed), so the package serves what it served before. The message names the phase it was in and the
  setting. No `Retry-After`: do not retry at once in a loop, since the same load usually meets the same bound; a
  retry later can succeed when the time went to waiting (another operation held the package, a database was slow).
- **400 with `reason: CONNECTION_CRASHED_BY_QUERY`:** the request crashed its connection's DuckDB instance. The
  message names DuckDB's error class (`INTERNAL` or `FATAL`) but not its text, which can quote a value. Do not resend it unchanged, here or on another replica: each run takes a
  connection down. Report it to the operator with the request.

For `CONNECTION_FAILED` and `CONNECTION_AUTH_FAILED` the body carries a fixed message, because the
driver's text can name a host or a user; it is in the server log.

An MCP tool's error carries the same `reason` beside its `error` and `suggestions`, so an agent or
harness can branch on `RESULT_TRUNCATED`, `CONNECTION_FAILED` or `CONNECTION_REPLACING` from `execute_query` as a REST client
does from the status. The fields the REST body carries beside `reason` (`refusalReason`, `unbuiltReason`, `extract`,
`extractFindings`, `problems`) come in the MCP error's `details`, under the same names, when the error has any.

A gate's refusal is a **403 with `reason: ACCESS_DENIED`**: supply the givens the gate reads.
A **403 with `reason: INHERITED_FILTER_UNVERIFIED`** is not a gate's: a `where:` the source
inherits could not be verified on it, or an `#(access_filter)` it inherits reads a field the model's
own text moved, so the model needs fixing and givens do not help. The message names the reason class.

A query sent with **`queryClass: index`** (the class a dimensional-index build sets) on a source that
declares a stored table of its own (`#(materialize)` on the source, or its own `#@ persist`; not one
it only inherits from a source it extends) is answered from that table or refused, never run live:
an index query reads every distinct value of the source, a full scan of the warehouse table the
stored one exists to spare. With no ready table of it bound, the answer is a **409 with
`reason: INDEX_SOURCE_UNBUILT`** and an `unbuiltReason`: `awaiting_build` (not built yet, or not
bound to the version that answered) or `refused` (the build plan refuses to build it; the package's
`refusedSources` says why). `building` and `failed` are reserved for a build's state, and a client
reads an absent or unknown value as `awaiting_build`. It is deferred, not wrong: retry once the table is
built. The message names the source as you queried it, never a table, path or connection. The
surface's 404s and the gates' 403s decide first, so a caller who may not query the source gets
exactly the answer an `interactive` query gets. Any other class, and a source with no declaration
of its own, is answered as before. One case still answers live: a table **is** bound but the
served copy declines it for this query (a time zone it was not built in, past its freshness
window, a column it left out), or a stored run fails and falls back to live.

This is a cost guard on the run target's **own** declaration, not a guarantee for every spelling
of the same data. An import rename (`import { pub is orders } from "…"`) keeps the source's
identity and is refused like the source itself. These still run live, built or not: a rename in a
model file (`source: renamed is orders`), an inline extension in the query
(`run: orders extend { … } -> { index: * }`), a `compose(…)` that resolves to a stored member, and
an index through a join into a stored source (`run: joiner -> { index: lk.* }`): `index: *` does
not descend into joins.

Starting a materialization (`POST …/packages/{pkg}/materializations`) answers, beside the version
reasons:

- **400 with `reason: BUILD_INSTRUCTIONS_INVALID`:** the body or the build instructions are not a run
  this package can take: a field of the wrong shape, an unknown `sourceEntityId`, a table named
  twice, a ledger entry that does not fit. The message names which; retrying unchanged fails the
  same way.
- **409 with `reason: MATERIALIZATION_CONFLICT`:** another run is active, or another run is writing a
  table this one would write: both clear on their own, so retry later. Or the package or version
  is served from a host manifest and the request has no `buildInstructions`, or a run of a version
  that is not latest touches the tables its versions share: neither clears until the request or
  the package changes. The message says which. **409 with `reason: BUILD_PLAN_UNAVAILABLE`:** the build plan
  could not be derived; reload the package.
- **409 with `reason: SIMULATION_ACTIVE`:** the server runs [simulated materialization](materialization.md#simulated-materialization)
  (`--materialize-simulate`, which a scaffolded workspace's `npm start` sets), which makes no
  materialization write. Not transient: restart without it to build a real table.

## Error reasons

An error body's `reason` names the condition when the status alone does not. It is an open string:
read a value you do not know as the status's generic case. Every value the server answers is below;
`errors.ts` declares the same set (`ErrorReason`), and the v0 spec lists it under `Error.reason`.

| Reason                            | Status             | Meaning |
| --------------------------------- | ------------------ | ------- |
| `TABLE_NOT_FOUND`                 | 404                | No table holds the name a table route was given: the resource is absent, not on another server. |
| `CONNECTION_FAILED`               | 502                | The database could not be reached, so the query never ran. Retry once, then report it. |
| `CONNECTION_AUTH_FAILED`          | 424                | The database rejected the connection's credentials. |
| `CONNECTION_NOT_FOUND`            | 424                | The model names a connection the environment does not have. |
| `CONNECTION_CRASHED_BY_QUERY`     | 400                | The request crashed its connection's DuckDB engine. Do not resend it. |
| `CONNECTION_SETUP_CRASHED`        | 424                | The connection's own setup crashes its DuckDB engine. |
| `CONNECTION_REPLACING`            | 503                | The connection's DuckDB instance is being replaced, or its DuckLake catalog is gone from it. `Retry-After: 5`. |
| `DUCKDB_STREAM_STALLED`           | 503                | A DuckDB stream returned no rows for `duckdb.streamStallTimeoutMs`, so its statement was interrupted; the connection serves the next one. `Retry-After: 5`; retry, and if it repeats ask the operator to raise the bound. |
| `CONNECTION_UNRECOVERABLE`        | 503                | This server does not reopen the connection until it restarts. No `Retry-After`; another replica can answer. |
| `STORE_UNRECOVERABLE`             | 503                | This server's own database (`publisher.db`) cannot be reopened. `Retry-After: 30`. |
| `ADMISSION_REFUSED`               | 503                | This server has no room for the request now. `Retry-After` from 5 to 10 (jittered from 0.26.0); retry here or elsewhere. |
| `UNAVAILABLE`                     | 503                | A part of this server is unavailable for now (the package-load worker pool failed, or the theme store is still initializing); the message says which. Not a limit, so nothing to raise. No `Retry-After`; retry shortly. |
| `CONNECTION_POOL_EXHAUSTED`       | 503                | Every session this server may open to one connection's database was busy for the whole wait; the message names the connection. `Retry-After: 5`. |
| `DATABASE_BUSY`                   | 503                | A package load's schema read found one connection's database out of room, or lost its session; the message names the connection. `Retry-After: 5`. |
| `PACKAGE_LOAD_TIMEOUT`            | 504                | A package load ran past `PUBLISHER_PACKAGE_LOAD_TIMEOUT_MS` (or its compile past twice `PUBLISHER_PACKAGE_LOAD_JOB_TIMEOUT_MS`) and was cancelled, nothing committed; the message names the phase and the setting. No `Retry-After`. |
| `EXTRACT_CATALOG_UNREADABLE`      | 503                | An extract's destination catalog could not be read here, with nothing served from it before. `Retry-After: 5`. |
| `EXTRACT_DECLARATIONS_UNREADABLE` | 503                | A route on a managed connection was refused because the package's `#(extract)` declarations could not be read. No `Retry-After`: only a package reload clears it. |
| `STORAGE_ACCESS_DENIED`           | 403                | The object store under an operator-configured data path refused the read. |
| `PATH_ACCESS_DENIED`              | 403                | The object store at a path the query or model names refused access. |
| `STORED_DATA_MISSING`             | 409                | A data file of a stored table or extract the query read is gone. It answers once the table is rebuilt. |
| `ACCESS_DENIED`                   | 403                | A gate (`#(authorize)`, `#(access_filter)`) refused the caller, or could not be decided. |
| `INHERITED_FILTER_UNVERIFIED`     | 403                | A `where:` the source inherits could not be verified against the fields it was written for. |
| `MATERIALIZATION_REFUSED`         | 422                | A valid materialization declaration this server will not build; `refusalReason` says why. |
| `TABLE_OWNED_ELSEWHERE`           | 409                | A build's `name=`, or a table drop, names a table this package does not own. |
| `TABLE_OWNERSHIP_UNVERIFIED`      | 409                | Who holds that table could not be read, so nothing proves it is this package's. |
| `TABLE_IN_USE`                    | 409                | A table drop refused: a committed run, a loaded package's binding, or a registered version's build manifest (loaded or not) names the table; `heldBy` names the holder when one is named, and otherwise the message says what to do. |
| `BUILD_INSTRUCTIONS_INVALID`      | 400                | A materialization create's body or build instructions are not a run this package can take. |
| `MATERIALIZATION_CONFLICT`        | 409                | A materialization run conflicts with another run or the package's binding. When a run of the package is already active, `activeMaterializationId` names it (and `activeVersion` its version, if any). |
| `BUILD_PLAN_UNAVAILABLE`          | 409                | The package's build plan could not be derived at load. Reload the package. |
| `BUILD_PLAN_REFRESHING`           | 503                | The build plan is being derived again after a connection change. `Retry-After: 5`. |
| `MANIFEST_UNAVAILABLE`            | 400, 422, 503, 500 | A build manifest could not be fetched or bound, and nothing of it was applied: nothing at the location, or the location refused the read, an expired signed URL included (400), not a build manifest (422), the location could not be reached or a transient database error (503, `Retry-After: 5`), or another server-side failure (500). The message names the class and no upstream status. |
| `INDEX_SOURCE_UNBUILT`            | 409                | An index query's source has no ready stored table; `unbuiltReason` says why. |
| `EXTRACT_AWAITING_BUILD`          | 409                | Deprecated: never sent since 0.25.0. An extract not built here answers `SOURCE_REFUSED` (`load-table-unbuilt`); 0.26.0 removed `detail.legacyReason`. |
| `EXTRACT_REFUSED`                 | 409                | Deprecated: never sent since 0.25.0. An extract refused when the package loaded answers `SOURCE_REFUSED` (its own `extract-*` finding code); 0.26.0 removed `detail.legacyReason`. |
| `CONTRACT_UNREADABLE`             | 400                | A `contractLocation` that a placement (publish), a manifest bind or a reload names holds no contract this server can use: nothing is there, it is a directory or other non-file, it is over the size limit, it is not JSON or not a contract, or a declared type in it is one the check cannot declare ([inputs](inputs.md#2-contracts)). A contract this release cannot fully decode (an input it cannot read, or a later `formatVersion`) is not refused: that part compiles live, with the warning `load-contract-unreadable`. Nothing it names is recorded, so a location recorded before stays in force: fix the location and send again, or, when the recorded one can no longer be read either, run the capture load and name the contract it returns. Any other read failure is a 500 (a transient one, a timeout, network error or object store 408, 429 or 5xx, only once retried with backoff); a malformed location is a 400 with no reason, and one outside the allowed roots is `CONTRACT_LOCATION_NOT_ALLOWED`. |
| `CONTRACT_LOCATION_NOT_ALLOWED`   | 400                | A `contractLocation` that a placement (publish), a dry run, a manifest bind or a reload names is not one this server may read: outside its package storage and every `contractLocationRoots` root, or holding a `.` or `..` segment, percent-encoding or a control character ([inputs](inputs.md#2-contracts)). Nothing is read or recorded. A location recorded earlier that the roots no longer admit compiles live, with the warning `load-contract-unreadable`. |
| `INPUTS_REFUSED`                  | 424                | A strict publish whose inputs fail their binding check ([inputs](inputs.md#4-the-binding-check)), or a capture load (`reload=true&strict=true`) whose capture its findings refused (`load-input-type-unchecked`, [inputs](inputs.md#2-contracts)); `inputFindings` lists every finding. |
| `INPUTS_GENERATION_STALE`         | 409                | A host's binding-record push (`PUT …/versions/{v}/inputs`) no newer than the generation the version has applied ([inputs](inputs.md#the-binding-record)); `appliedGeneration` gives it, and nothing was applied. The record already applied, sent again at its generation, answers 200 instead. |
| `COMPILE_SUPERSEDED`              | 409                | A version's load was superseded by newer binding records while it compiled, three times in a row ([inputs](inputs.md#the-binding-record)), so nothing was loaded. Transient: send the request again. |
| `SOURCE_REFUSED`                  | 409                | No binding satisfies the queried source's contract ([inputs](inputs.md#5-serving-and-refusal)): an input it reads fails its binding check, or its stored table or extract is past its freshness bound and has no live answer (`load-table-expired`: an extract, `freshness.fallback="refuse"`, or a refused upstream); or, from 0.26.0, two manifest entries claim the compiler key of a table the query reads (`load-table-key-conflict`: the host must send one, and a build alone does not clear it); `finding` says which. The rest of the package serves. Since 0.25.0 it replaces `EXTRACT_EXPIRED`, `EXTRACT_AWAITING_BUILD` and `EXTRACT_REFUSED` for an extract's reader (finding `load-table-expired`, `load-table-unbuilt`, or the extract's own `extract-*` code), and `extract` naming the extract. Not retried on another replica, except `load-table-unbuilt` with an `extract` object, retried once ([extracts](extracts.md#the-extract_-errors), "Retries"). |
| `MODEL_REFUSED`                   | 409                | The queried model file of a published version was refused at load: it, or a file it imports, did not compile on a load with no previous model ([inputs](inputs.md#5-serving-and-refusal)); `finding` carries the compile error. The rest of the version serves. |
| `VERSION_LOAD_REFUSED`            | 422                | A published version refused whole at load: its `index.malloy` did not compile ([inputs](inputs.md#4-the-binding-check)); `inputFindings` holds the `load-curation-refused` finding. |
| `EXTRACT_TARGET_REFUSED`          | 400                | A package-scoped read of a table the package declares an extract target. |
| `EXTRACT_REFINEMENT_REFUSED`      | 400                | A refinement of an extract's target that its stored copy cannot answer. |
| `EXTRACT_TIMEZONE_REFUSED`        | 400                | A `timezone:` query reads a stored zone-dependent truncation of an extract. |
| `EXTRACT_DESCRIBE_ORIGIN_REFUSED` | 400                | The extract describe route was asked about a DuckDB, DuckLake or MotherDuck connection. |
| `SKILL_SETS_UNAVAILABLE`          | 409                | The package's skill sets could not be read at load. Reload the package. |
| `WORKFLOW_NOT_SERVED`             | 404                | The manifest declares the workflow and the package refuses it. |
| `WORKFLOW_NOT_DECLARED`           | 404                | The manifest declares no workflow of that name. |
| `SKILL_SET_NOT_SERVED`            | 404                | The manifest declares the skill set and the package refuses it. |
| `SKILL_SET_NOT_DECLARED`          | 404                | The manifest declares no skill set of that name. |
| `PACKAGE_INSTALLED_FROM_LOCATION` | 409                | A write to a package a reload fetches again from its location, which would discard it. |
| `FILE_EXISTS`                     | 409                | A create-only report write found a file at the path. |
| `SIMULATION_ACTIVE`               | 409                | Simulated materialization is on, so the server makes no materialization write. |
| `ROLE_NOT_SERVING`                | 403                | The process runs with `role: build`, which answers only the routes a host drives, and this is not one of them. |
| `RESULT_TRUNCATED`                | 502                | The database answered with fewer rows than it reported, and no row limit cut them. |
| `QUERY_RESOURCES_EXHAUSTED`       | 503                | The database engine could not finish the query in the memory it may use, or could not spill to disk (a package sandbox cannot). Not the query's fault. A retry may succeed once other queries sharing the memory finish. Otherwise narrow the query, or raise `PUBLISHER_DUCKDB_MEMORY_LIMIT` (`PUBLISHER_DUCKDB_DESTINATION_MEMORY_LIMIT` for a stored table's reads, when set). The body's `cause` says which: `memory` (DuckDB ran out of the memory available to the query, which the queries on one instance share; also when a spill outgrew the space it may use) or `spill_refused` (the query needed to spill, and a package sandbox may not). |
| `RESULT_SHAPE_MISMATCH`           | 502                | The database answered, but a row does not fit the schema Malloy declared for the result. |
| `PACKAGE_VERSION_MISSING`         | 400                | A versioned publish whose `publisher.json` has no `version`. |
| `PACKAGE_VERSION_INVALID`         | 400                | A versioned publish whose `version` is not a semantic version. |
| `VERSION_ID_INVALID`              | 400                | A requested `versionId` is not a semantic version. |
| `VERSION_NOT_FOUND`               | 404                | The package has no such version. |
| `ENVIRONMENT_NOT_FOUND`           | 404                | The environment the request names is not served (watch mode also answers it for an environment with no packages). |
| `PACKAGE_NOT_FOUND`               | 404                | The package the request names is not served by the environment. A package without the version asked for is `VERSION_NOT_FOUND`. |
| `PACKAGE_FETCH_FAILED`            | 424, 502           | A package location (an https, `gs://`, `s3://` or Azure Blob Storage one) could not be fetched. 424: it answered no (nothing is there, a missing Azure blob included, or the request or its credential was refused, an expired signed URL included, or a path of this server's that holds nothing); re-sign or fix the location, and send again. 502, with `Retry-After: 5`: it could not be reached (a 408, 429 or 5xx, a reset, a timeout, a TLS error); send again shortly. A GitHub clone is classified by git's own text (a repository that is not found or asks for a credential is a 424, a network, DNS or TLS failure a 502); a clone failure it cannot place, this server's own disk failing included, stays a 500. The message says which, and names no upstream status. |
| `PACKAGE_ARCHIVE_INVALID`         | 400                | An archive this server will not extract: not a zip, corrupt, or holding a symbolic link. Never retried. A tree with no `publisher.json` is a `400` with no reason on an install with no versions (a versioned publish of one is `PACKAGE_VERSION_MISSING`). |
| `INVALID_REQUEST`                 | 400                | A manifest bind's body, or the `manifestLocation` or `contractLocation` it names, is malformed; resending it unchanged fails the same way. (A version id that is not a version is `VERSION_ID_INVALID`; a manifest that cannot be read is `MANIFEST_UNAVAILABLE`.) A package `location` the URL parser rejects is malformed too. |
| `VERSION_CONFLICT`                | 409                | That version is already published with different content. |
| `PACKAGE_IS_VERSIONED`            | 409                | The package has published versions, which are immutable, so it cannot be changed in place. |
| `PACKAGE_SCOPE_CONFLICT`          | 409                | A publish, unarchive or promotion to `latest` of a version whose materialization scope differs from the package's (its `latest`'s, or with no `latest` its unarchived versions'); `packageScope` and `requestedScope` name the two. |
| `PACKAGE_NAME_CASE_CONFLICT`      | 409                | A publish whose package name differs only in letter case from a package the environment holds (its folder included): the two would share a folder on a case-insensitive file system. Publish under the existing spelling, or choose another name. |
| `PACKAGE_NOT_VERSIONED`           | 409                | A package update named a new `location` for a package with no versions: publish it as a version. |
| `VERSION_IS_LATEST`               | 409                | The version is `latest`, so it cannot be archived, or deleted while other versions remain. |
| `VERSION_IS_LAST_ACTIVE`          | 409                | The version is the package's last in service, so it cannot be archived, or deleted while archived ones remain. |
| `VERSION_BUILDING`                | 409                | A materialization of the version is running, so it cannot be archived or deleted yet. |
| `VERSION_NOT_LATEST`              | 409                | An auto-run of a version other than `latest` in a package whose versions share their tables. |
| `DELETE_INCOMPLETE`               | 503                | A package or environment delete could not reclaim what it owns: a build still running, or a warehouse table whose drop failed or whose ownership could not be read. Nothing was removed; send the delete again to finish it (since 0.27.0). |
| `ENVIRONMENT_FOLDER_SHARED`       | 409                | An environment delete whose folder is also another registered environment's (their names differ only in letter case, on a case-insensitive file system), or holds it, or lies inside it. Deleting it would delete the other's files, so nothing was removed (since 0.27.0). |
| `PACKAGE_TREE_CHANGED`            | 409                | The package's files changed while the version was being published (a file swapped for a link or for another file). Nothing was placed; publish again (since 0.28.0). |
| `VERSION_ARCHIVED`                | 410                | The version is archived. |
| `VERSION_REGISTRY_UNBOUND`        | 409                | The environment's version registry is not bound yet, so it cannot publish a version. Retry once the environment is added. |

A materialization run is not a response, so a run that fails carries no HTTP status. Its record
says why in its `metadata`, where Publisher has a code: `errorCode`, beside `errorRetryable`. Like
the reasons above, the set is open, and a client treats a code it does not know as a generic failure.

| `metadata.errorCode` | `errorRetryable` | Meaning                                                                                                                                                                                                                                                                                                                                                                                                         |
| -------------------- | ---------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `RUN_INTERRUPTED`    | `true`           | The process running the run went away mid-run: its shutdown interrupted it (`error` "Interrupted: the server shut down"), a later boot found it unsettled ("Interrupted: the server restarted during this run"), or its lease lapsed. Its inputs had nothing to do with it, so building it again can succeed. The run is `FAILED`, never `CANCELLED`, which says someone asked for it to stop ([local-state.md](local-state.md#a-run-and-a-shutdown)). |
| `RUN_TIMED_OUT`      | `false`          | The run passed `materialization.runTimeoutSeconds` (off by default) and was ended (`error` "Timed out: the run passed materialization.runTimeoutSeconds", `metadata.timedOut` `true`). Building it again would likely run as long, so it is not retryable: a scheduled run's retry is its schedule's next occurrence. The run is `FAILED`, never `CANCELLED`, which says someone asked for it to stop ([configuration.md](configuration.md)). |

## Live API explorer

The running server hosts the full, interactive **Swagger UI** and the OpenAPI 3.1 spec:

| URL                                    | What                                                                       |
| -------------------------------------- | -------------------------------------------------------------------------- |
| **http://localhost:4000/api-doc.html** | Interactive Swagger UI — browse every endpoint, see schemas, try requests. |
| **http://localhost:4000/api-doc.yaml** | The raw OpenAPI 3.1 spec (feed it to codegen or Postman).                  |

The Console's footer **Publisher API** link opens the same explorer.

The spec file ships inside the npm package, so every running server serves `/api-doc.yaml` even
with no internet access. `/api-doc.html` loads the Swagger UI assets from a CDN, so in a sandbox
that blocks CDNs the page can come up blank; the YAML is the dependable artifact. Without a
running server, the same spec is at
`https://raw.githubusercontent.com/malloydata/publisher/main/api-doc.yaml`.

![The interactive Swagger UI Publisher serves at /api-doc.html](screenshots/api-explorer.png)

> **Why isn't the explorer embedded directly in this page?** GitHub-rendered Markdown strips the
> JavaScript that Swagger UI needs, so an interactive explorer can't live inside a `.md` file on
> GitHub. Open the hosted URL above instead. (A docs site that permits inline HTML — e.g.
> docs.malloydata.dev — can embed Swagger/Redoc against `/api-doc.yaml`.)

## Generated clients

The spec drives the generated TypeScript types and clients the server, the SDK and the CLI use;
regenerate them after any spec change with `bun run generate-api-types` (server and SDK) and
`bun run generate-api-types:cli`. There is no supported Python client: call the
REST API directly, as the standard-library example in
[AGENTS.md section 7](../AGENTS.md#7-working-unattended-the-rest-api) does, or generate a client of
your own from the spec.
