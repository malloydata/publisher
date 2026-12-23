<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Configuration

> What this is: the complete runtime configuration reference — the config file, every environment
> variable and CLI flag, the OOM/operational-tuning knobs, and the metrics that observe them. For how
> to _run_ the server, see [deployment.md](deployment.md).

Publisher reads its runtime configuration from `publisher.config.json` and a handful of environment
variables. Every CLI flag below has an env-var equivalent; pass either.

## Bring your own config

Pass `--config <path>` to point the server at a specific `publisher.config.json`, or place a
`publisher.config.json` in the directory you launch from. Both forms override the bundled default.

[`publisher.config.json.example`](../publisher.config.json.example) lists every setting the file can
hold, at its key, with its default, or `null` where it has none, so a copy of it changes nothing; keep
the keys you change. It leaves out the launch settings, which decide which file is read, and
`materialize.simulate`, which a file must not carry: a config file travels between servers, so that
setting is a variable or a flag only, and startup fails when the file carries it. The
`retrieval` block's keys are all `null` there: the block is checked as one object and supplies its own
defaults (see [Providers and the retrieval settings](#providers-and-the-retrieval-settings)). It is generated from
the settings registry by `bun run generate-settings-reference`, and CI fails when it falls behind.

```bash
# Point at a directory that holds your own publisher.config.json + packages
npx @malloy-publisher/server --port 4000 --config /path/to/your/publisher.config.json

# Or cd into that directory and rely on the implicit lookup
cd /path/to/your/project && npx @malloy-publisher/server --port 4000
```

Your packages can live anywhere; they do not have to be inside this repo. A package `location` may be
absolute, start with `~/`, or be relative to the directory holding the config it appears in. Keeping
a config next to the packages it points at means the two move together, which is what makes the
config worth committing:

```
my-data/
  publisher.config.json
  sales/                    # your package: publisher.json + sales.malloy
```

```json
{
  "environments": [
    {
      "name": "local",
      "packages": [{ "name": "sales", "location": "./sales" }]
    }
  ]
}
```

The package directory format itself (`publisher.json` fields, models, data files) is documented in
[packages.md](packages.md).

Do not author packages under `publisher_data/`. That is storage Publisher manages for itself: it
publishes each configured package into it as a version (under `--watch-env`, a local one is read
from its source directory instead, and nothing is placed there for it), and `--init` deletes the
whole tree.

The publish is the part that surprises people: **without `--watch-env`, a package is served as
the immutable version its `publisher.json` declares, so edits to your source directory are never
read**, however many times you save or reload — a `?reload=true` still answers 200, with the
version unchanged. Local authoring means starting the server with `--watch-env <env>`, which
serves the environment's local packages from their source directories, where they are, and
live-reloads them. To ship an edit from a server that is not watching, bump the `version` and
publish the package again.

`--watch-env` takes effect on any boot, with no `--init`: a package an earlier boot published into
`publisher_data/` is served from its source while the flag is on, and its versions stay, so a boot
without the flag serves them again. A configured package with no version and no copy there (one only
a watched boot served) is published as its `publisher.json` version on the next boot without the
flag, so it needs a `version`, and later edits reach an unwatched boot only with a new one. A
package folder an older release linked to its source (a symlink, or a junction on Windows) is still
read; nothing creates one any more.

A `location` can also be a `https://github.com/...`, `gs://`, or `s3://` URL, which Publisher
downloads. A GitHub location of the form `https://github.com/<owner>/<repo>/tree/<ref>/<path>` is
cloned at that branch or tag (one path segment, so a ref with a `/` in its name cannot be named this
way); one without `/tree/<ref>` is cloned at the repository's default branch. A `<ref>` that is not
a branch or a tag of the repository (a commit SHA, a deleted branch) is cloned at the default branch,
with a warning in the log. From 0.27.0 the version also records the branch it was cloned at (its
`gitRef`), and the package reports a `location-ref-not-found` warning on every load, so its owner sees
that it is served from somewhere other than the ref they named. A version published before 0.27.0
has no `gitRef` and never reports the warning, and publishing the same content again does not add
one: publish a new version to have it checked. A ref is written only in the path, as
`<owner>/<repo>/tree/<ref>`: a GitHub location with a query (`https://github.com/<owner>/<repo>?ref=v1`)
is refused, naming the location without it, because a git ref cannot contain `?`. Only that package
fails to load, under `loadErrors` in `/status`; the environment's other packages load. A `#` is part of
the ref. Only local directories are eligible for `--watch-env`.

A `location` in Azure Blob Storage is written
`https://<account>.blob.core.windows.net/<container>/<path>`, where `<path>` names one `.zip`
archive, downloaded and extracted (an `abfss://` location is refused: that form is DuckLake
storage's); a package in Azure is always one archive, so a folder or any
other blob is refused with 400. `<path>` is URL text, as the Azure portal and a browser copy it:
`sales%20data/v1.zip` is the blob `sales data/v1.zip`, and a literal `%` is written `%25`. Publisher reads it as
its own Azure identity, through the Azure SDK's
`DefaultAzureCredential`: workload identity on AKS, a managed identity, a service principal in
`AZURE_TENANT_ID`, `AZURE_CLIENT_ID` and `AZURE_CLIENT_SECRET`, or an `az login` on a developer
machine. That identity needs **Storage Blob Data Reader** on the container. A Blob URL that carries
a query, a SAS link, is not read as that identity: it is a signed `https://` `.zip`, downloaded with
the link and recorded without the query (see [packages.md](packages.md#serving-a-package)). A missing
blob or container answers `424 PACKAGE_FETCH_FAILED`, as does a refusal (a 403, say), and an Azure
answer the server cannot use (a 408, 429 or 5xx, a request that could not be sent) answers `502`.
A host written with `:443` or a trailing dot is read as the plain host.

To add a BigQuery-backed sample (`bigquery-hackernews`) alongside the bundled examples, copy
[`packages/server/publisher.config.example.bigquery.json`](../packages/server/publisher.config.example.bigquery.json)
over your `publisher.config.json` and set `GOOGLE_APPLICATION_CREDENTIALS`. For the database
connection reference (BigQuery, Snowflake, Postgres, DuckDB, and more), see
[connections.md](connections.md).

## Environment variables & CLI flags

Every setting below is one entry in the settings registry (`packages/server/src/settings/registry`),
and this table is generated from it. Each dot in a key is one level of nesting in the file, as in
`{"admin": {"allowedHosts": …}}`. Each setting's variable, flag and file key are derived from its
key, as the configuration design ([#1474](https://github.com/malloydata/publisher/pull/1474)) set out;
a name that shipped before that is listed under "Deprecated names", still read, with a startup
warning.

Startup fails, with a message saying what to change, on any of these:

- a value that does not parse;
- an unknown flag, an unknown key in the file, a dotted key in the file (nest it instead), or a
  section of the file that is not an object;
- a flag with no value after it or an empty one (`--watch-env "$UNSET"`), a value flag followed by
  another flag where its value belongs, a switch followed by a word that is not a flag (write
  `--no-x` to turn `x` off), or any other argument that is neither a flag nor a flag's value;
- a launch setting (`root`, `config`, `useBundledDefault`, `initializeStorage`, `watchEnvironments`)
  in the file, or a setting that is never read from it (`materialize.simulate`,
  `snowflake.applicationName`);
- an old name and a new one given different values;
- a deprecated boolean name given a value it has always read differently from every other boolean,
  such as `INITIALIZE_STORAGE=1`, which it read as off. Write the value it was read as
  (`INITIALIZE_STORAGE=false`), not the same text under the derived name, where it reads the other
  way.

A removed setting's name is not one of them: it is ignored with a warning, so a deployment can keep
it set while it may still roll back (`servingApiEnabled`, whose `false` is read as `role: admin`,
still refuses a value neither true nor false). A key in the file that starts with `$`, such as `$schema`, is
left to editors and never read.

<!-- settings-reference:start (generated from src/settings/registry; run `bun run generate-settings-reference`) -->

| Setting | Env var | CLI flag | Deprecated names | Default | Meaning |
| --- | --- | --- | --- | --- | --- |
| `frozenConfig` | `PUBLISHER_FROZEN_CONFIG` | `--frozen-config`, `--no-frozen-config` |  | `false` | Refuse changes to environments, packages and the theme through the API. |
| `role` | `PUBLISHER_ROLE` | `--role <value>` |  | `serve` | `serve` runs the main API, MCP and the Console, and the environments they serve. `build` runs the main API with only the routes a host drives, listed under [Process roles](#process-roles), and answers every other main-API route `403` with `reason: ROLE_NOT_SERVING`; it mounts neither MCP nor the Console, and it refuses `PUBLISHER_ADMIN_CATALOG_DATABASE` and the admin API's port beside it. `admin` runs only the admin API (catalogs, tables, loads): it requires `PUBLISHER_ADMIN_PORT`, loads no environments (so watch mode is absent), and refuses to start if the config declares environments. It names the API the process serves, not a privilege: it grants nothing over `serve`, and a local or sandbox process never sets it, since `serve` already runs the admin API on its own port once `PUBLISHER_ADMIN_PORT` is set. `adminApiEnabled` is separate and applies to every role. Replaces `servingApiEnabled`, which still works but is deprecated: `servingApiEnabled: false` is read as `role: admin` with a warning, `true` only warns, and a `servingApiEnabled` that disagrees with a `role` that is set fails startup. Keep `servingApiEnabled: false` (or `PUBLISHER_SERVING_API_ENABLED=false`) beside `role: admin` until no rollback target predates 0.26.3, or roll an admin process back only to an image that reads `role`: an older image ignores `role` and defaults `servingApiEnabled` to true, so it would start the main API and MCP beside the admin listener while holding the catalog credential. Set together, the two start as admin with one deprecation warning. |
| `adminApiEnabled` | `PUBLISHER_ADMIN_API_ENABLED` | `--admin-api-enabled`, `--no-admin-api-enabled` |  | `true` | The top-level `adminApiEnabled` setting ([below](#server-settings-top-level-of-publisherconfigjson)); overrides the config file. |
| `port` | `PUBLISHER_PORT` | `--port <n>` |  | `4000` | REST + static-app HTTP port. |
| `host` | `PUBLISHER_HOST` | `--host <addr>` |  | `0.0.0.0` | Host binding for the REST server, and the fallback for the MCP server. Set `127.0.0.1` to keep both loopback-only. |
| `rateLimit` | `PUBLISHER_RATE_LIMIT` | `--rate-limit <n>` |  | `0` (no limit) | Maximum requests per minute one client may make to the REST server; over it, requests get `429`, `reason: RATE_LIMITED`, with `RateLimit-*` headers until the minute rolls over. Unset or `0` means no limit; any other value must be a non-negative integer or startup fails. `/health*`, `/metrics` and `/api/v0/status` are never limited. Clients are told apart by the connection's peer address, so behind a reverse proxy every client shares one bucket: rate-limit at the proxy there, or leave this unset. The MCP port is not covered. |
| `refuseOnDrift` | `PUBLISHER_REFUSE_ON_DRIFT` | `--refuse-on-drift`, `--no-refuse-on-drift` |  | `true` | A published version compiles against its stored input contract and holds each table it reads to it on every load (docs/inputs.md). On, an input whose check fails is bound to the refusal provider: the sources that read it, and everything that depends on them, answer 409 `SOURCE_REFUSED`, and the rest of the version serves; the source answers again, with no reload, once the check passes. Off is observe mode: every load compiles against the live tables, as before contracts, and the check only reports (`/status` `inputFindings`). It is the switch that turns drift refusal off if it misbehaves. |
| `inputs.recheckSweepSeconds` | `PUBLISHER_INPUTS_RECHECK_SWEEP_SECONDS` | `--inputs-recheck-sweep-seconds <n>` |  | `0` (off) | Opt-in: re-check every loaded published version's inputs on Publisher's own timer, every this many seconds, by the same path as a `mode: refused` re-check (docs/inputs.md, §4, "When it runs"), so drift no query hit, such as a retyped column, is found and refused, and a version heals once its inputs pass. Each delay is spread by a fifth either way; an environment runs at most two timed re-checks at once, this sweep's and the refused-table timer's together, and the sweep takes at most one of them, so a refused version's re-check is never held back by it; each re-check takes the version's lock and is admitted by the memory governor like any load. A version not loaded is not re-checked, and its timer stops when it unloads or the server closes. A version holding a refusal a missing table or a dropped or retyped column made keeps the refused-table timer's shorter backoff instead. Each re-check costs a schema read per table the version reads, uncached; on Snowflake a `DESCRIBE` can resume a suspended warehouse. `0`, the default, is off: only versions holding a refusal are re-checked on the timer. At most `1700000` (about 19.7 days), which keeps the spread delay within what a timer can wait. Must be an integer from 0 to 1700000, or startup fails. |
| `strictPublish` | `PUBLISHER_STRICT_PUBLISH` | `--strict-publish`, `--no-strict-publish` |  | `true` | A strict load (docs/inputs.md, §4) refuses only on a finding with severity `error`: a publish whose package text is wrong answers 400, and one whose inputs fail their binding check answers 424, each with every finding. A warning (`load-type-field-precision`, `load-contract-large`, and the package warnings a load reports) is returned with the answer and never refuses. A publish request's `strict` query parameter overrides this for that request. A publish request that carries a `contractLocation` places a version its host already accepted, and is not strict unless it says `strict=true`. |
| `contractLargeColumns` | `PUBLISHER_CONTRACT_LARGE_COLUMNS` | `--contract-large-columns <n>` |  | `5000` | A published version's inferred input contract (docs/inputs.md) covers every column of every source it exports, and the columns everything else in it reads. Above this many columns, summed over every table it reads, each load that checks the contract reports the warning `load-contract-large`, naming the column and table counts. It never refuses anything, and there is no cap. Narrow the package's exported sources with `accept:` and `except:` to shrink the contract. Must be a positive integer, or startup fails. |
| `contractLocationRoots` | `PUBLISHER_CONTRACT_LOCATION_ROOTS` | `--contract-location-roots <name>` |  | _none_ | A host keeps each published version's input contract (docs/inputs.md, section 2) and names it as `contractLocation` on a placement, bind or reload. A `contractLocation` must be under the environment's package storage or under one of these roots: a `gs://bucket/prefix`, an `s3://bucket/prefix`, an Azure Blob Storage `https://<account>.blob.core.windows.net/<container>/prefix`, or an absolute local path. A root matches by whole path segments of the same scheme and bucket: `gs://bucket/prefix` admits `gs://bucket/prefix/v1/contract.json`, never `gs://bucket-other/...` or `gs://bucket/prefix2/...`; a whole bucket is written `gs://bucket/`. A location with a `..` or `.` segment is refused, as is an object-store one with an empty segment, percent-encoding or a backslash; a local one is a path as the server's platform reads it (on Windows, `C:\contracts\v1.json` or a `file://` URL of one), resolved through its symlinks first and read at the resolved path. A local root is one only where the server's platform reads it as absolute: a drive path such as `C:\contracts` is accepted everywhere but is a root only on a Windows server, and is ignored elsewhere. Nothing a request names (its `manifestLocation` included) widens this. Empty by default: package storage only. A relative path, `/` or a drive alone, another scheme, a bucket with no `/` after it, an empty segment, a backslash outside a Windows drive path, or a `?`, `#` or control character fails startup. |
| `frameAncestors` | `PUBLISHER_FRAME_ANCESTORS` | `--frame-ancestors <value>` |  | `'self'` | `Content-Security-Policy: frame-ancestors` value sent on **every** document this server returns -- the Console and in-package `public/` files alike -- controlling which origins may embed a page in an iframe. Defaults to same-origin only; set it to the origins that embed you (`https://app.example.com`), or to `*` to restore the previous any-origin behaviour. |
| `callerHeader` | `PUBLISHER_CALLER_HEADER` | `--caller-header <value>` |  | `x-publisher-caller` | The request header whose value the per-query access record copies as `caller`: the identity the gateway in front of Publisher asserts. Opaque to Publisher; see [access-record.md](access-record.md). |
| `versionPromotion` | `PUBLISHER_VERSION_PROMOTION` | `--version-promotion <value>` |  | `on-publish` | `on-publish` or `explicit`: what publishing a package version does to its `latest`. `on-publish` moves `latest` to the new version unless a higher one already is; `explicit` never moves it, so only `PUT .../packages/{package}/latest` does, for an orchestrator that decides when a version is ready. Also settable as `versionPromotion` in `publisher.config.json`; the variable wins. Any other value fails startup. See [package-versions.md](package-versions.md). |
| `modelPage` | `PUBLISHER_MODEL_PAGE` |  |  | `explorer` | `explorer` or `viewer`: the page the Console shows for a model, reported on `/status` as `modelPage`. `explorer` is the [Explorer](explorer.md), which builds queries; the server's restricted mode and `#(authorize)` bound what those queries can read. `viewer` shows the model viewer, which builds no query, and also takes the Explorer's "Data sources" dialog out of the legacy notebook; there a given's option list also quotes every name. The Console keeps both pages, and shows the viewer if `/status` cannot be read. Any other value fails startup. |
| `rest.includeHiddenFilesAndSources` | `PUBLISHER_REST_INCLUDE_HIDDEN_FILES_AND_SOURCES` | `--rest-include-hidden-files-and-sources`, `--no-rest-include-hidden-files-and-sources` |  | `false` | Whether the REST API accepts `includeHiddenFilesAndSources=true` on `GET …/models`, `GET …/models/{path}`, `GET …/entities` and `POST …/models/{path}/query`. With it a caller lists, reads and queries the files and sources a package's `index.malloy` hides, so turn it on only for an authoring server (a scaffolded workspace's `npm start` passes `--rest-include-hidden-files-and-sources`) or where a gateway in front lets just the package's editors send it. Off (the default), a request that sends `true` answers 400 naming this setting; `false` or no value passes. `/status` reports it as `includeHiddenFilesAndSources`, and the Console offers a hidden file's Code view only when it is on. MCP has its own switch, `mcp.includeHiddenFilesAndSources`. |
| `root` | `PUBLISHER_ROOT` | `--root <dir>` | `SERVER_ROOT`, `--server_root` | `.` (cwd) | Where Publisher keeps its own storage (`publisher_data/`, `publisher.db`), and where it looks for `publisher.config.json` when `--config` is not passed. |
| `config` | `PUBLISHER_CONFIG` | `--config <path>` | `PUBLISHER_CONFIG_PATH` | _unset_ | Path to the `publisher.config.json` to read, instead of the one in the server root. A path that does not exist is reported at startup, and the server starts with no environments. |
| `useBundledDefault` | `PUBLISHER_USE_BUNDLED_DEFAULT` | `--use-bundled-default`, `--no-use-bundled-default` |  | on unless `root` or `config` is given; never in tests | Set to `true` to fall back to the sample config bundled inside the installed package when neither `--config` is passed nor a `publisher.config.json` exists at the server root. The server sets this itself on a zero-flag start (so a bare `npx @malloy-publisher/server` boots the samples); passing `--config` or `--root` leaves it unset. Because the bundled config lives inside the install, relative package locations resolve against the server root in this mode rather than the config's directory. |
| `initializeStorage` | `PUBLISHER_INITIALIZE_STORAGE` | `--initialize-storage`, `--no-initialize-storage`, `--init` | `INITIALIZE_STORAGE` | `false` | Set to `true` (or pass `--init`) to **wipe persisted storage** (`publisher_data/`) and re-sync it from the config on boot. A first boot with empty storage loads the config automatically, so you only need this to reset state or pick up config changes. The search index (stored value reads, embeddings and LLM output) is kept, since each entry is reused only while what it was built from is unchanged; the rows of a package the config no longer lists are deleted. Also exposed as the `start:init` / `start:dev:init` scripts. |
| `check` | `PUBLISHER_CHECK` | `--check`, `--no-check` |  | `false` | For CI. Reads the config as written (the `--config` file, or `publisher.config.json` in the server root; never the bundled samples and never stored state), loads every package it names into a temporary server root it deletes afterwards, prints one line per problem to stdout (`<file>:<line>:<col>: error: <message> [<env>/<package>]`), then `PUBLISHER_CHECK_OK`, `PUBLISHER_CHECK_FAILED` or `PUBLISHER_CHECK_ERROR` to stderr. Exits `0` when everything loaded, `1` when anything did not, and `2` when it could not check (no config, a config or setting that does not parse, storage that would not open). Binds no port, writes nothing to the server root, and writes no `.mcp.json`. See [Check mode](#check-mode-for-ci). |
| `checkFailOnWarnings` | `PUBLISHER_CHECK_FAIL_ON_WARNINGS` | `--check-fail-on-warnings`, `--no-check-fail-on-warnings` |  | `false` | With `check`, also fail (exit `1`) when a package that loaded carries a `warn`-severity entry in its `warnings` (a render tag the renderer cannot apply, a refused `#@ persist`, a report that does not resolve, and the like). Off, those are printed as `warning:` lines and counted, and do not fail the check. A finding with severity `error` fails the check either way. Has no effect without `check`. |
| `watchEnvironments` | `PUBLISHER_WATCH_ENVIRONMENTS` | `--watch-environments <name>`, `--watch-env <name>` | `PUBLISHER_WATCH` | _none_ | Dev only. Serve the named environment's local-dir packages from their source directories, where they are (nothing is linked or copied under publisher_data/), and watch them, so edits to your source recompile that package and live-reload any open pages. Takes effect on any boot, with no --init. Repeat the flag or use a comma-separated list to serve several in place; only the first one auto-reloads. Leave unset in production, where packages are copied and stay decoupled from their source. |
| `mcp.port` | `PUBLISHER_MCP_PORT` | `--mcp-port <n>` | `MCP_PORT`, `--mcp_port` | `4040` | MCP HTTP port. Serves the MCP tools (`list_packages`, `get_context`, `execute_query`, `compile_model`, `reload_package`, `get_status`, `search_malloy_docs`, `search_database_schema`, `get_skill`, `get_workflow`, `get_skill_set`, `list_reports`, `show_report`, and the panel-only `report_api`) and the agent skills as MCP prompts. `list_packages` is listed first because it is where an agent starts: `get_context` requires an environment and package in its `scopes`, and those names come from there. |
| `mcp.host` | `PUBLISHER_MCP_HOST` | `--mcp-host <addr>` | `MCP_HOST`, `--mcp_host` | `host` when given, else `127.0.0.1` | Host binding for the MCP server. Takes precedence over `PUBLISHER_HOST`. Set `0.0.0.0` to expose MCP on the network, behind an authenticating gateway. |
| `mcp.corsOrigins` | `PUBLISHER_MCP_CORS_ORIGINS` | `--mcp-cors-origins <name>` | `MCP_CORS_ORIGINS` | _none_ | Comma-separated origins allowed to read a cross-origin response from the MCP endpoint; `*` allows any. Unset or empty sends no `Access-Control-Allow-Origin` at all. |
| `mcp.configFileEnabled` | `PUBLISHER_MCP_CONFIG_FILE_ENABLED` | `--mcp-config-file-enabled`, `--no-mcp-config-file-enabled` | `PUBLISHER_NO_MCP_CONFIG`, `--no-mcp-config` | `true` | Whether the server writes a `.mcp.json` into its working directory on startup, so an agent opened there finds this server. It is skipped when the directory already has one, is your home directory or the filesystem root, is inside a git working tree, or the MCP port bound is not the one requested. The deprecated `PUBLISHER_NO_MCP_CONFIG` and `--no-mcp-config` say the opposite: `PUBLISHER_NO_MCP_CONFIG=1` is `false` here. A value no boolean reading accepts, including one an env file left quotes around, fails startup. See [The `.mcp.json` the server writes](#the-mcpjson-the-server-writes). |
| `mcp.includeHiddenFilesAndSources` | `PUBLISHER_MCP_INCLUDE_HIDDEN_FILES_AND_SOURCES` | `--mcp-include-hidden-files-and-sources`, `--no-mcp-include-hidden-files-and-sources` |  | `false` | Offer includeHiddenFilesAndSources on MCP execute_query, for authors testing curation. |
| `mcp.appOrigin` | `PUBLISHER_MCP_APP_ORIGIN` | `--mcp-app-origin <value>` | `MCP_APP_ORIGIN` | http://localhost:`port` | The origin (`scheme://host[:port]`, no path) the `show_report` panel, an MCP App that hosts such as Claude Desktop draw inside the conversation, loads `/mcp-app/report.js` and `/mcp-app/report.css` from, and the address the tool's "Open in Publisher" link points at. It is declared as the panel's only resource domain. The panel's data never comes from here: every request it makes goes back through the MCP host as a `report_api` tool call. Set it when the REST server is reached at another address, such as behind a gateway (`https://publisher.example.com`). The host's browser fetches those two files with no credentials, so behind a gateway that authenticates everything the panel stays blank: expose only `/mcp-app/*` without authentication, and keep every other path on that origin behind the gateway, because the rest of the REST API is unauthenticated and includes writes. |
| `mcp.trace` | `PUBLISHER_MCP_TRACE` | `--mcp-trace <value>` |  | _unset_ | `retrieval` writes a one-line trace summary of each ranked `get_context` call to the server log, and adds nothing to any response. Any other value fails startup. |
| `admin.port` | `PUBLISHER_ADMIN_PORT` | `--admin-port <n>` | `--admin_port` | _unset_ (off) | Port for the admin API (`admin-api-doc.yaml`): the operator's surface: the DuckLake catalogs in `PUBLISHER_ADMIN_CATALOG_DATABASE` as resources (create a catalog, load a file into a table, list and drop tables, reclaim old snapshots' storage), and watch mode as one resource, `GET`/`PUT`/`DELETE /watch-mode`. Off unless set. Unauthenticated, like the main API. See [ducklake.md](ducklake.md#managing-ducklake-catalogs-the-admin-api). |
| `admin.host` | `PUBLISHER_ADMIN_HOST` | `--admin-host <addr>` | `--admin_host` | `127.0.0.1` | Host binding for the admin API. Deliberately not moved by `PUBLISHER_HOST`: putting the main API on every interface does not expose the admin operations. Widen it only inside the network the orchestrator calls from, never behind a public ingress. A widened listener answers the loopback names plus the Host names in `PUBLISHER_ADMIN_ALLOWED_HOSTS`, so list the names its callers use. |
| `admin.allowedHosts` | `PUBLISHER_ADMIN_ALLOWED_HOSTS` | `--admin-allowed-hosts <name>` |  | _none_ | Comma-separated Host names the admin API answers besides `localhost`, any address in `127.0.0.0/8` and `[::1]`, compared by name alone (no port), without regard to case and ignoring one trailing dot on the request's `Host`. A request for any other name, an empty `Host` or `0.0.0.0` is refused `403 HOST_NOT_ALLOWED` (HTTP/1.1 with no `Host` at all gets `400` from the HTTP parser), so a page reaching the listener by a DNS name it controls (DNS rebinding) is refused. The one exception is a probe: a request to `/health*`, or to `/metrics` on an admin-only process, with no `Origin` or `Sec-Fetch-Site` is answered on an IP-address `Host`, so probes and scrapes reach it by pod IP. Name what callers use to reach a widened listener, such as the Kubernetes service name or `host.docker.internal`. An entry is a hostname, an IPv4 address or a bracketed IPv6 address, with no scheme, port or path and no leading `.` or `*`; anything else fails startup. Startup logs a warning when `PUBLISHER_ADMIN_HOST` is off loopback and this is empty. A request with an `Origin` other than its own, or a `Sec-Fetch-Site` other than `same-origin` or `none`, is refused `403 CROSS_ORIGIN_REFUSED` whatever this lists. A proxy that rewrites `Host` owns this check. |
| `admin.requestTimeoutMs` | `PUBLISHER_ADMIN_REQUEST_TIMEOUT_MS` | `--admin-request-timeout-ms <n>` |  | `600000` (10 min) | How long the admin listener lets a request run before closing its connection. A table PUT or a load answers only when the table is written, so a large table needs longer than the main API's ten minutes; raise this for the caller's largest write, and keep the caller's own timeout above it. Applies to the admin listener alone: the main API and MCP listeners keep ten minutes. |
| `admin.loadSlots` | `PUBLISHER_ADMIN_LOAD_SLOTS` | `--admin-load-slots <n>` |  | `1` | How many admin table loads, table copies (`PUT` of a `source`) and compactions this process runs at once. Each is its own DuckDB session capped at `PUBLISHER_ADMIN_MEMORY_LIMIT` and `PUBLISHER_ADMIN_MAX_TEMP_DIRECTORY_SIZE`, so size the pod for this many of them together. One that finds every slot busy waits up to 60 seconds for one, then answers `503 LOAD_BUSY` with `detail.cause` `slot`. |
| `admin.memoryLimit` | `PUBLISHER_ADMIN_MEMORY_LIMIT` | `--admin-memory-limit <value>` |  | `1.5GB` | The `memory_limit` of the DuckDB session an admin table load or table PUT runs in, as a flat DuckDB size (`1.5GB`, `512MB`). The session uses the lower of this and `PUBLISHER_DUCKDB_MEMORY_LIMIT`, so a pod whose general limit is smaller is never raised by the default: to give a load more than 1.5GB, raise both. A keyed load and a keyless replace both size their comparison passes to half of the session's effective limit. Validated at startup. |
| `admin.maxTempDirectorySize` | `PUBLISHER_ADMIN_MAX_TEMP_DIRECTORY_SIZE` | `--admin-max-temp-directory-size <value>` |  | `6GiB` | The `max_temp_directory_size` of the DuckDB session an admin table load or table PUT runs in, as a flat DuckDB size (`6GiB`, `20GB`). Keep it under the pod's ephemeral storage. A load or table PUT that outgrows it (or the memory limit) answers `422 LOAD_TOO_LARGE`; a full disk is a `500`. Validated at startup. |
| `admin.catalogDatabase` | `PUBLISHER_ADMIN_CATALOG_DATABASE` |  |  | _unset_ | A libpq connection string (keyword or `postgres://` form) for the Postgres database holding the catalogs the admin API manages. Unset, the admin API's catalog routes answer `503 CATALOG_DATABASE_NOT_CONFIGURED`. The string also opens the connection that holds a table load's advisory lock, so it must name one host (no `service`, `hostaddr` or list of hosts, and no `PGSERVICE` or `PGHOSTADDR` in the environment; either fails startup). It also refuses what the lock connection cannot honor: `channel_binding=require`, `gssencmode=require`, any `require_auth`, `sslcrl`, `sslcrldir`, an `ssl_min_protocol_version` of `TLSv1.3` (from the string or the matching `PG*` variable), a missing or unreadable `sslrootcert`, `sslcert` or `sslkey` file, and `sslmode=verify-ca` with no `sslrootcert` while `NODE_EXTRA_CA_CERTS` is unset. It must reach Postgres directly or through a session-mode pooler, not a transaction-mode one such as PgBouncer. |
| `admin.storage.provider` | `PUBLISHER_ADMIN_STORAGE_PROVIDER` | `--admin-storage-provider <value>` |  | _unset_ (local paths) | The credential the admin API reads and writes catalogs' data paths with: `s3` (with `PUBLISHER_ADMIN_STORAGE_KEY_ID`, `PUBLISHER_ADMIN_STORAGE_SECRET`, and optionally `PUBLISHER_ADMIN_STORAGE_REGION` and `PUBLISHER_ADMIN_STORAGE_ENDPOINT`), `s3_credential_chain` (the host's identity; optional region), `gcs` (an HMAC key pair in the key id and secret variables), or `azure_credential_chain` (Azure Blob Storage through the host's own Azure identity, an AKS pod's workload identity; needs `admin.storage.accountName`, and catalogs' data paths written `abfss://<container>@<account>.dfs.core.windows.net/<path>`). An unknown value or missing key fails startup. |
| `admin.storage.keyId` | `PUBLISHER_ADMIN_STORAGE_KEY_ID` | `--admin-storage-key-id <value>` |  | _unset_ | Access key id (s3) or HMAC key id (gcs). |
| `admin.storage.secret` | `PUBLISHER_ADMIN_STORAGE_SECRET` |  |  | _unset_ | Secret access key (s3) or HMAC secret (gcs). |
| `admin.storage.region` | `PUBLISHER_ADMIN_STORAGE_REGION` | `--admin-storage-region <value>` |  | _unset_ | Region of the s3 bucket. |
| `admin.storage.endpoint` | `PUBLISHER_ADMIN_STORAGE_ENDPOINT` | `--admin-storage-endpoint <value>` |  | _unset_ | Endpoint of an s3-compatible store. |
| `admin.storage.accountName` | `PUBLISHER_ADMIN_STORAGE_ACCOUNT_NAME` | `--admin-storage-account-name <value>` |  | _unset_ | Azure storage account of the catalogs' data paths (azure_credential_chain). |
| `query.maxRows` | `PUBLISHER_QUERY_MAX_ROWS` | `--query-max-rows <n>` | `PUBLISHER_MAX_QUERY_ROWS` | `100000` | Maximum rows returned per query on every query surface (`/connections/.../sqlQuery`, model query, MCP `executeQuery`). Forwarded to the connector / Malloy `runnable.run` as the effective row limit; queries that exceed the cap fail with HTTP 413. Set to `0` to disable. A caller-supplied `rowLimit` smaller than the cap is preserved. |
| `query.maxResponseBytes` | `PUBLISHER_QUERY_MAX_RESPONSE_BYTES` | `--query-max-response-bytes <n>` | `PUBLISHER_MAX_RESPONSE_BYTES` | `50000000` (50 MB) | Maximum JSON-serialized response size, for ad-hoc SQL and model queries. Streaming-capable connections (Postgres, DuckDB) enforce mid-stream and abort the driver immediately; non-streaming connections enforce post-buffer. Exceeding the cap fails with HTTP 413. Set to `0` to disable. See the note below the table. |
| `query.defaultRowLimit` | `PUBLISHER_QUERY_DEFAULT_ROW_LIMIT` | `--query-default-row-limit <n>` | `PUBLISHER_DEFAULT_QUERY_ROW_LIMIT` | `1000` | Default `LIMIT` applied to model queries that don't include their own. Always ≤ `PUBLISHER_QUERY_MAX_ROWS`. `0` is rejected. |
| `query.timeoutMs` | `PUBLISHER_QUERY_TIMEOUT_MS` | `--query-timeout-ms <n>` |  | `300000` (5 min) | Wall-clock timeout per query (all surfaces). Wired to the underlying SDK via `AbortSignal`; queries that exceed the budget are aborted and return HTTP 504. Set to `0` to disable. |
| `query.maxTimeoutMs` | `PUBLISHER_QUERY_MAX_TIMEOUT_MS` | `--query-max-timeout-ms <n>` |  | `query.timeoutMs` | The most a query request's own `timeoutMs` may ask for (the REST query route and MCP `execute_query`); a request over it is refused with HTTP 400 (MCP `InvalidParams`) naming the cap. Defaults to `query.timeoutMs`, so nothing changes until an operator raises it, for long scans a caller asks for by name. The REST and MCP listeners keep a request's socket open for this long plus 30 s, never less than 10 minutes, so a query that asked for more than 10 minutes is not cut off; headers and keep-alive keep their 10 minutes. `0` sets no cap, and the sockets then set no timeout. |
| `query.maxConcurrent` | `PUBLISHER_QUERY_MAX_CONCURRENT` | `--query-max-concurrent <n>` | `PUBLISHER_MAX_CONCURRENT_QUERIES` | `32` | Per-pod cap on simultaneous in-flight work (HTTP + MCP share the same slot pool). Covers queries and the two authoring surfaces that also reach the database: `compile`, which resolves source schemas against the connection, and `sqlSource`, which runs a live introspection. When the cap is reached, new requests fail fast with HTTP 503 (or the MCP-error equivalent). A model query, REST or MCP, takes its slot once its model resolves, so a request whose model does not resolve answers its 404 even at the cap, and a package load holds no slot. A query whose driver call never settles (MySQL and Trino ignore the cancel; a dead connection answers nothing) gives its slot back after twice the query's own timeout (the request's `timeoutMs`, else `query.timeoutMs`: 10 minutes at the default), with a warning; with timeouts off (`0`) there is no such bound. Size it for authoring traffic as well as query traffic; set to `0` to disable. |
| `query.metadataEnabled` | `PUBLISHER_QUERY_METADATA_ENABLED` | `--query-metadata-enabled`, `--no-query-metadata-enabled` | `PUBLISHER_QUERY_METADATA` | `false` | `on` attaches per-query metadata to every statement, as a leading SQL comment where the connection has no native tag; `off` attaches none. Any boolean spelling is read; the deprecated `PUBLISHER_QUERY_METADATA` reads only `on` and `off`. See [query-metadata.md](query-metadata.md). |
| `snowflake.applicationName` | `PUBLISHER_SNOWFLAKE_APPLICATION_NAME` |  |  | _unset_ | The name every Snowflake session Publisher opens reports to Snowflake as its client application (`CLIENT_ENVIRONMENT:APPLICATION` in `SNOWFLAKE.ACCOUNT_USAGE.SESSIONS`). A Snowflake technology partner sets it to the connection string identifier it registered with the Snowflake Partner Network, so Snowflake can attribute the sessions to it. Unset, Publisher sets none and each driver reports its own default. Applied on both Snowflake paths: the snowflake-sdk connection behind live queries and connection tests (`application`), and, in the Docker image, the ADBC driver behind DuckDB-attached Snowflake and an extract's build passthrough (`adbc.snowflake.sql.client_option.app_name`, set by the driver shim in `packages/server/adbc-shim/`). The ADBC driver puts its own `[ADBC][Go-<version>]` prefix in front of the name, so those sessions report `[ADBC][Go-<driver version>]<name>`. Must start with a letter, followed by 1 to 50 letters, digits, `.`, `-` or `_`, which is snowflake-sdk's rule; anything else fails startup, and the value is not trimmed, so a trailing newline from a secret file fails it too (the shim reads the variable as it is). An environment variable only, with no flag or config-file key: the ADBC driver sees only the process environment, so any other source would tag one path and not the other. |
| `memory.maxBytes` | `PUBLISHER_MEMORY_MAX_BYTES` | `--memory-max-bytes <n>` | `PUBLISHER_MAX_MEMORY_BYTES` | `0` (the governor is off) | Enables the RSS-based memory governor. When set, the governor samples process RSS every `PUBLISHER_MEMORY_CHECK_INTERVAL_MS` ms and rejects new package loads and queries with HTTP 503 once RSS crosses `PUBLISHER_MEMORY_HIGH_WATER_FRACTION × PUBLISHER_MEMORY_MAX_BYTES`, until it drops below `PUBLISHER_MEMORY_LOW_WATER_FRACTION ×`. While it refuses, it also gives memory back: when it activates and at most every 30 s after, it flushes DuckDB's allocator (on Linux, memory every instance freed goes back to the system; on macOS and Windows DuckDB uses the system allocator and the flush does nothing) and lowers then restores the `memory_limit` of up to eight DuckDB instances a pass with no statement in flight, whose configuration is not locked and that carry no DuckLake or MotherDuck catalog, resuming after the last one on the next pass; once the pressure has lasted 60 s, each pass also unloads the least recently used loaded package version that is not its package's `latest`, has gone unserved for 5 minutes, has no DuckDB statement in flight on its sandbox, no build of it registered, and serves no stored table from its own in-memory sandbox. An unloaded version loads again on its next request, once loads are admitted. Each release is logged and counted in `publisher_memory_releases_total{action}`. When set, it is also the memory ceiling `duckdb.memoryLimit` is derived from. Unset or `0` disables. |
| `memory.highWaterFraction` | `PUBLISHER_MEMORY_HIGH_WATER_FRACTION` | `--memory-high-water-fraction <n>` |  | `0.8` | High-water mark (fraction of `PUBLISHER_MEMORY_MAX_BYTES`). Must be in `(0, 1)` and strictly above the low-water mark. |
| `memory.lowWaterFraction` | `PUBLISHER_MEMORY_LOW_WATER_FRACTION` | `--memory-low-water-fraction <n>` |  | `0.7` | Low-water mark (fraction of `PUBLISHER_MEMORY_MAX_BYTES`). Hysteresis: back-pressure clears when RSS dips below this value. |
| `memory.checkIntervalMs` | `PUBLISHER_MEMORY_CHECK_INTERVAL_MS` | `--memory-check-interval-ms <n>` |  | `5000` | RSS sampling interval (ms). Minimum 100. |
| `memory.backpressureEnabled` | `PUBLISHER_MEMORY_BACKPRESSURE_ENABLED` | `--memory-backpressure-enabled`, `--no-memory-backpressure-enabled` | `PUBLISHER_MEMORY_BACKPRESSURE` | `true` | Set to `false` to turn off the memory governor's 503 refusals while it keeps sampling RSS and reporting it. For an operator who needs the refusals off, for example while a workload's memory profile is investigated, without a code change. |
| `memory.stuckReadinessAfterMs` | `PUBLISHER_MEMORY_STUCK_READINESS_AFTER_MS` | `--memory-stuck-readiness-after-ms <n>` |  | `600000` (10 minutes) | The memory governor's escape from a pressure it cannot relieve. Refusing work frees nothing when the memory above the high-water mark is native (DuckDB's buffers and allocator, not the JS heap), so back-pressure can hold for good on a pod that answers every query 503. The governor counts it stuck once back-pressure has held this long with native memory (RSS less the heap in use) outweighing the heap, no work in flight at any sample (a query, until its handler ends the response or settles, even after its client went away; a query that begins under back-pressure counts once it has run a second, since admission refuses queries and loads within milliseconds, and no stuck decision is made on a sample while one has just begun; a package load, dry run, build-plan re-derivation, container check or read, manifest bind or version table reclaim; an environment being added; an admin table load; a materialization run from its create until it settles; a retrieval index build), and RSS never falling by 5% or more below where the window began. Any sample that breaks a condition starts the window again. Stuck, `/health/readiness` answers 503 (the orchestrator routes elsewhere if it probes readiness: give a Kubernetes container a `readinessProbe` on it), a warning logs RSS, heap, native and the open DuckDB instances by owner, and `publisher_memory_stuck` reads 1. It clears when back-pressure clears, RSS falls by 5% or more below where the window began (a smaller fall does not clear it), or work starts. Heap pressure never counts: refusing work lets the collector catch up. `0` turns the rule off, and with it `memory.stuckExitAfterMs`. Read only while `memory.maxBytes` is set. |
| `memory.stuckExitAfterMs` | `PUBLISHER_MEMORY_STUCK_EXIT_AFTER_MS` | `--memory-stuck-exit-after-ms <n>` |  | `1200000` (20 minutes) | The last resort after `memory.stuckReadinessAfterMs`: still stuck this long after readiness began failing, the governor logs an error with RSS, heap, native and the open DuckDB instances by owner and shuts the process down as SIGTERM does, without the drain (access records and telemetry flushed, the store closed), exiting with code `1`; should that shutdown hang, it exits 60 seconds past `shutdown.gracefulCloseTimeoutSeconds` anyway. A shutdown already under way is left to finish, and the exit is armed only once the server has bound its listeners. **Something must restart the process:** Kubernetes does, as does Docker with a restart policy (`--restart unless-stopped`); a server run by hand, or by a supervisor that does not restart it, stays down, so set this to `0` there, wherever the server reads it: a flag wins over the variable, which wins over the file. A restart releases the native memory nothing else could, and drops every loaded package, which the new process loads again. With the defaults the process exits at least 30 minutes after the conditions first held together: the waits run from when every condition last began to hold, not from when back-pressure set in. Both waits are timed on a monotonic clock, so a wall-clock step neither cuts them short nor stretches them. `0` keeps the process running and unready until the condition clears. Read only while `memory.maxBytes` is set. |
| `packageLoad.workers` | `PUBLISHER_PACKAGE_LOAD_WORKERS` | `--package-load-workers <n>` | `PACKAGE_LOAD_WORKERS` | `1` | Worker processes for package compilation. Must be ≥ 1. |
| `packageLoad.jobTimeoutMs` | `PUBLISHER_PACKAGE_LOAD_JOB_TIMEOUT_MS` | `--package-load-job-timeout-ms <n>` | `PACKAGE_LOAD_JOB_TIMEOUT_MS` | `120000` (2 min) | The compile budget of one package load, in its package-load worker. The worker starts none of the work it does for the main thread (render-tag results, pre-aggregation companions and the build plan) after three quarters of it, and leaves what remains to the main thread. A job still running at twice it has its worker stopped, and the load fails with HTTP 504 `PACKAGE_LOAD_TIMEOUT`. The whole load, its fetch, its waits and the main thread's work after the compile included, is bounded by `packageLoad.timeoutMs`, which stops the job sooner when the load runs out of time first. |
| `packageLoad.timeoutMs` | `PUBLISHER_PACKAGE_LOAD_TIMEOUT_MS` | `--package-load-timeout-ms <n>` |  | twice `packageLoad.jobTimeoutMs` | Bounds a package load until the package is committed. A request load (a publish, a dry run, a reload with `?reload=true` or `reload_package`) counts from the request's arrival, so the fetch of the package's location and the waits for the package's lock and for a package-load worker count. A load nobody waits on (a boot load, a watch-mode recompile, a background retry, a manifest bind's recompile) counts from when a worker takes its job, so a boot with many packages queued behind one worker does not time out the last of them. A rebind that compiles nothing (a manifest naming the tables the models already compile over) takes no worker, and counts from its own start. The first load of a published version, which every request and query needing that version shares, counts from its own start, so restoring its files and its waits for the files lock and for a worker count; a request that runs out of time waiting on it answers 504 and stops waiting, while the shared load keeps its own deadline and, if it finishes, serves later requests. Either way it covers the compile, the schema reads it makes and the main thread's work after it. At the deadline the load is cancelled: a git clone is killed and an S3 request aborted (a GCS download is only no longer waited on), the queued or running worker job is stopped, and a cancel is sent to the database for every Postgres statement the load sent (a cancel that does not reach the database leaves its statement running on its session); a statement on another database (DuckDB, BigQuery, Snowflake and the rest) is not cancelled and runs to its end, and the load answers promptly only because its worker is terminated and a main-thread phase stops at the next phase check. Nothing is committed (save a same-version publish's new `manifestLocation`, recorded before its load, and the input contract a published version's first load captured and stored before the deadline passed, each of which the 504's message names), the package keeps serving what it served before, and the load fails with HTTP 504 `PACKAGE_LOAD_TIMEOUT`, its message naming the phase it was in; a boot or watch load reports it in `/status` `loadErrors` with the code `package-load-timeout`. A publish, a reload or a `reload_package` whose client disconnects is cancelled the same way until it commits: a same-version publish that has recorded its new `manifestLocation` runs its bind to the end despite a disconnect. A same-version publish of a version already loaded whose bind runs out of time is not a 504: as any bind failure, it answers 200 with `manifestBindingStatus: bind_failed`. Defaults to twice `packageLoad.jobTimeoutMs`, the longest a load's compile could already run. |
| `packageLoad.schemaCacheBytes` | `PUBLISHER_PACKAGE_LOAD_SCHEMA_CACHE_BYTES` | `--package-load-schema-cache-bytes <n>` | `PACKAGE_LOAD_SCHEMA_CACHE_BYTES` | `16777216` (16 MiB) | Serialized size of the table and SQL schemas each package-load worker keeps across loads, so a model's repeated and later requests for the same table skip the round trip to the main thread. Least recently used entries go first. Scoped per environment and per connection instance, so editing a connection drops its entries. An explicit refresh (a reload with `?reload=true` or `reload_package`, or a publish) fetches every table and SQL schema the package reads again, in the connection's own cache too, and every worker drops its old entry; a watch-mode recompile and a boot read the cached schemas. Heap use is a few times the serialized size. `0` disables it; empty takes the default, and a value that is not a byte count stops the server from starting. |
| `sessions.queryPoolSize` | `PUBLISHER_SESSIONS_QUERY_POOL_SIZE` | `--sessions-query-pool-size <n>` |  | `4` | The size of each Postgres or SQL Server connection's `query` pool: the most of its queries that hold a session at once in this server. Each connection also has a catalog connection, a second set of sessions on the same login that carries only its schema, catalog and collation reads and its connection tests, whose `query` pool takes the same size, so catalog reads never wait behind queries or builds. A connection's own `queryPoolSize` replaces it for that connection. A connection's sessions never count against another's, and nothing is shared per database: a database reached by N connections from R servers can hold up to N × R × (this + `sessions.buildPoolSize` + this) sessions, so size it with [the sizing rule](connections.md#sizing-database-sessions) under the database's `max_connections` and each role's `CONNECTION LIMIT`. When the pool is full a query waits up to `sessions.waitMs` in its queue, then fails with HTTP 503 `CONNECTION_POOL_EXHAUSTED`. Replaces `sessions.perDatabase` (and `postgres.poolMax`), which is ignored with a warning and not translated. |
| `sessions.buildPoolSize` | `PUBLISHER_SESSIONS_BUILD_POOL_SIZE` | `--sessions-build-pool-size <n>` |  | `2` | The size of each Postgres or SQL Server connection's `build` pool: the most sessions its materialization and extract builds hold at once in this server, apart from its queries. A federated build holds two, its DuckDB attach and its own statement, so a pool of 1 refuses one at once (`sessions-cap-too-small`), and at 2 a second federated build on the same connection waits. A connection's catalog connection opens no build sessions. A connection's own `buildPoolSize` replaces it for that connection. |
| `sessions.total` | `PUBLISHER_SESSIONS_TOTAL` | `--sessions-total <n>` |  | `64` | The most database sessions this server holds open at once across every connection, catalog connections and DuckDB attaches included: the backstop above every connection's pools when a server holds many connections. A login that would cross it closes another connection's idle session first, or waits. |
| `sessions.waitMs` | `PUBLISHER_SESSIONS_WAIT_MS` | `--sessions-wait-ms <n>` |  | `10000` (10 s) | How long a statement waits in its connection's pool queue for a session before it fails with HTTP 503 `CONNECTION_POOL_EXHAUSTED` and a `Retry-After`. An interactive caller's wait (a schema search, a `.sql()` read for an authoring compile); a package load's, publish's or bind's catalog read waits until its own deadline instead, and a materialization or extract build's statement as long as a build statement may run (`sessions.buildStatementTimeoutMs`, or without limit when that is `0`). |
| `sessions.queueMax` | `PUBLISHER_SESSIONS_QUEUE_MAX` | `--sessions-queue-max <n>` |  | `100` | How many callers may wait for a session in each pool of each connection (its `query` pool, its `build` pool, its catalog connection's `query` pool). One more fails at once with HTTP 503 `CONNECTION_POOL_EXHAUSTED`. `0` lets none wait. |
| `sessions.idleMs` | `PUBLISHER_SESSIONS_IDLE_MS` | `--sessions-idle-ms <n>` |  | `10000` (10 s) | How long a session may sit idle before it is closed, so an idle server holds no sessions. `0` closes a session as soon as it is given back. |
| `sessions.maxLifetimeMs` | `PUBLISHER_SESSIONS_MAX_LIFETIME_MS` | `--sessions-max-lifetime-ms <n>` |  | `1800000` (30 min) | A session is closed when it is given back after this long since it logged in, busy or not, so a failover or a credential rotation is picked up. `0` sets no limit. |
| `sessions.loginsPerSecond` | `PUBLISHER_SESSIONS_LOGINS_PER_SECOND` | `--sessions-logins-per-second <n>` |  | `5` | The rate of the token bucket every login of one connection goes through; its catalog connection has a bucket of its own. A caller that finds no idle session and no token waits in the queue. A login that fails still spends its token, so a database that refuses logins is not asked faster than this. A connection with `pooler: "transaction"` logs in to its pooler once per statement and skips the bucket; its pools and the breaker still apply to it. A connection test's fresh login takes a token like any other, unless it is behind a transaction-mode pooler, where it logs in to the pooler as its statements do. The sessions a DuckDB attach opens itself are counted against a pool or `sessions.total`, not the bucket. |
| `sessions.loginBurst` | `PUBLISHER_SESSIONS_LOGIN_BURST` | `--sessions-login-burst <n>` |  | `5` | The size of the login token bucket: how many logins one connection may take back to back before `sessions.loginsPerSecond` applies. |
| `sessions.breaker` | `PUBLISHER_SESSIONS_BREAKER` | `--sessions-breaker`, `--no-sessions-breaker` |  | `true` | When a database refuses a login for lack of connections (Postgres `53300`, which covers a role's `CONNECTION LIMIT`, or a pooler's refusal; SQL Server 17809, its `user connections` limit, or Azure SQL's 10928, 10929 or 10936), that connection's two pools drop, in proportion, to the sessions it has open now less one, at least one, and climb back by one with each login that succeeds or each 5 s cool-down that passes. Another connection to the same database is not lowered; it trips its own breaker if it meets the refusal too. For the 5 s after a refusal no login is tried: a caller only a new login could serve fails at once with `503 CONNECTION_POOL_EXHAUSTED`, `pool.cause` `breaker` and a `Retry-After` of the cool-down left, and one whose connection holds a session that can come free waits for it. `false` turns it off; a refused login then still holds the next one back for 1 s. |
| `sessions.queryStatementTimeoutMs` | `PUBLISHER_SESSIONS_QUERY_STATEMENT_TIMEOUT_MS` | `--sessions-query-statement-timeout-ms <n>` |  | `query.timeoutMs` less 30 s | The `statement_timeout` a session gets while it runs a query. By default 30 s less than `query.timeoutMs`, so the database cancels the statement first, which answers 504 as a timeout, like the route's own: 270 s at the default 300 s. Under 60 s it keeps half of `query.timeoutMs` instead, never less than 1 s or more than `query.timeoutMs`; at `query.timeoutMs` `0` (no timeout) it is `0` too. A request's own `timeoutMs` gets the same rule. A connection's own `statementTimeoutMilliseconds` wins when it is lower. On SQL Server, which has no server-side statement timeout, Publisher times the whole statement on the wall clock, from the session's lend to its return, whether its rows are still streaming or its reader has paused: at the deadline the statement fails with `ETIMEOUT`, which answers 504 as a timeout too, an attention cancels it on the server, and its session is closed. A SQL Server connection's own `requestTimeoutMs` wins when it is lower; one that sets none is not held to the connector's 10 min default. Set it to override; `0` sets none, leaving the connection's. |
| `sessions.buildStatementTimeoutMs` | `PUBLISHER_SESSIONS_BUILD_STATEMENT_TIMEOUT_MS` | `--sessions-build-statement-timeout-ms <n>` |  | `3600000` (60 min) | The `statement_timeout` a session gets while it runs a materialization or extract build's statement. A statement past it is cancelled on the database, its session destroyed, and the build fails as a timed-out build does. A connection's `buildStatementTimeoutMs` replaces it for that connection, higher or lower; a connection's own `statementTimeoutMilliseconds` still wins when it is lower. `0` sets none. |
| `sessions.metadataStatementTimeoutMs` | `PUBLISHER_SESSIONS_METADATA_STATEMENT_TIMEOUT_MS` | `--sessions-metadata-statement-timeout-ms <n>` |  | `30000` (30 s) | The `statement_timeout` a session gets while it runs a schema, catalog or collation read, or a connection test. Shorter than a query's, so a catalog read stuck on a busy database ends instead of holding its session. A connection's own `statementTimeoutMilliseconds` wins when it is lower. On SQL Server it is a wall-clock deadline on the whole statement, as for a query. `0` sets none, leaving the connection's. |
| `duckdb.extensionFetchPolicy` | `PUBLISHER_DUCKDB_EXTENSION_FETCH_POLICY` | `--duckdb-extension-fetch-policy <value>` | `EXTENSION_FETCH_POLICY` | `on-demand` | Whether the server may fetch DuckDB extensions from the network at runtime. `on-demand`: a missing extension is installed on first use (unchanged prior behavior). `local-only`: never install, and disable DuckDB's implicit auto-install — a locally-present (e.g. image-baked) extension still loads, but a missing one fails with an actionable error naming the extension. Use `local-only` for air-gapped / pinned-image deployments. See [ducklake.md](ducklake.md#duckdb-extension-provisioning). |
| `duckdb.memoryLimit` | `PUBLISHER_DUCKDB_MEMORY_LIMIT` | `--duckdb-memory-limit <value>` |  | derived: half the memory ceiling divided by `duckdb.memoryBudgetInstances`, at least `128MiB` | DuckDB `memory_limit` applied to **every** DuckDB session and instance Publisher owns, package sandboxes included, as a flat value (`1GB`, `512MB`) passed to DuckDB verbatim, except a storage destination's instance, which takes `duckdb.destinationMemoryLimit` when that is set and, when it is not and this limit is derived, half the memory ceiling. **Unset derives one:** half the memory ceiling, divided by `duckdb.memoryBudgetInstances`, and never below `128MiB`. The ceiling is `memory.maxBytes` when it is set, else the tightest cgroup memory limit on the process (its own cgroup's or an ancestor's, v2 `memory.max` or v1 `memory.limit_in_bytes`, as `/proc/self/cgroup` names them: a container's limit, or a systemd unit's `MemoryMax` outside one), else the host's physical memory; the server logs the value it derived and where the ceiling came from. Half, because `memory_limit` bounds only what DuckDB holds: its allocator keeps freed memory beyond it, and the JavaScript heap, thread stacks and native buffers share the process. Without a limit, DuckDB sizes its own default at roughly 80% of the container's memory computed **per instance**, so N instances in one process commit N times that share, and the kernel kills the process while each of them still believes it is inside its budget. Measured in a 3 GiB container: three instances each reported a 2.3 GiB limit, 6.9 GiB of committed budget against 3 GiB of real memory. A cap sized for too few instances overcommits the same way: a server set to `768MB` grew to about 110 instances, about 84 GB of caps in an 8 GiB pod, and reached the pod's cap with an 18 MB JavaScript heap. `off` restores that per-instance default. **Sizing:** count 1 metadata store + 1 serve-shape gate session + 1 environment lookup funnel + one per environment `duckdb` connection (each named connection, file-backed or `:memory:`, opens its own instance) + one sandbox per loaded package version that holds a .parquet, .csv or .xlsx file or looks up `duckdb` or an unnamed connection (each opened in the main thread and kept until the version is released; package-load workers open none) + one per storage destination per environment + one per in-flight materialization build, and nothing bounds concurrent builds. `publisher_duckdb_instances` and `publisher_duckdb_memory_bytes` report the count and the memory by owner. DuckDB does not reserve the limit up front, so an idle instance costs far less than its limit: the limit caps what it may reach, and it is the sum of the caps that has to fit. Once the boot load is done the server sums the caps of the instances it holds and warns, and `/status` reports `duckdbMemoryOvercommit`, when that sum exceeds the ceiling. **Admin loads** are the exception: an admin table load's session takes `admin.memoryLimit` (default `1.5GB`), held only to an operator's explicit, lower `duckdb.memoryLimit`, never to the derived one, so size its memory from `admin.memoryLimit`, not from `duckdb.memoryBudgetInstances`; the overcommit sum counts an open load's session at that cap. Too low fails a query with a DuckDB out-of-memory error and leaves the process up, which is the intended trade against losing the pod and every package on it. An instance a fatal error abandons is never closed, so it keeps up to this limit until a restart: the abandon cap holds connections down, not memory, and the worst case is the abandoned count times this limit on top of the live instances; alert on any non-zero `publisher_duckdb_abandoned_instances`. Validated at startup. |
| `duckdb.memoryBudgetInstances` | `PUBLISHER_DUCKDB_MEMORY_BUDGET_INSTANCES` | `--duckdb-memory-budget-instances <n>` |  | `8` | The divisor of the `memory_limit` the server derives when `duckdb.memoryLimit` is unset: each DuckDB instance may hold half the memory ceiling divided by this, and never less than `128MiB`. In a 4 GiB container at the default `8`, that is 256 MiB an instance. Raise it when the server holds more instances than this at once and their queries are small (many packages, each with a few CSV or Parquet files), so their caps add up to less; lower it when few instances run large local queries. The instances that matter are the ones that hold memory at once: an idle sandbox holds little, but its caches grow toward its cap as it serves. Ignored when `duckdb.memoryLimit` is set (or `off`). Read at startup; an integer from 1 to 100000. |
| `duckdb.threads` | `PUBLISHER_DUCKDB_THREADS` | `--duckdb-threads <value>` |  | `4`, or the CPUs available when fewer | The size of the thread pool each DuckDB instance Publisher opens starts with, unless the connection sets its own `threads`; a storage destination's instance is resized to `duckdb.destinationThreads` when that is set. DuckDB's own default is one thread per core **per instance**, and Publisher opens many instances in one process: one sandbox per loaded package (and per version), one per file-backed DuckDB, DuckLake or Azure connection, one per in-flight materialization build, plus the metadata store. Measured on an 18-core host: about 15 threads per loaded package. The pools are fixed when each instance opens, so they add up, and the process fails when they reach the thread limit (`kern.num_taskthreads`, 12,288 per process on macOS; on Linux the cgroup `pids.max`, which Kubernetes and `docker run --pids-limit` often set to a few thousand): DuckDB reports `thread constructor failed: Resource temporarily unavailable`, and under Bun the process aborts with `panic: A C++ exception occurred`, taking every package with it. **Sizing:** count the instances as for `PUBLISHER_DUCKDB_MEMORY_LIMIT` and keep (instances × this) well under the limit. A higher value buys parallelism within one large local query (a scan of package-local Parquet or CSV); a dashboard's small queries rarely use more than a few threads. The default is `4`, or the CPUs the process may use when fewer (the host's, bounded by a cgroup v1 or v2 CPU quota), so it never starts a larger pool than DuckDB itself would. **Async I/O threads:** DuckDB 2.0 also starts a pool of async I/O threads per instance, four per CPU by default (72 on an 18-core host), beside this one. Each instance takes as many async threads as it has threads (`async_threads`), so this setting bounds both; measured on DuckDB 2.0.1 with two threads, an instance that reads a Parquet file grew the process by about 73 threads under DuckDB's default and about 3 with the cap. `off` restores DuckDB's one-per-core default, and its four-per-CPU async pool, the behaviour before this setting existed. Applies at instance open, so a change takes effect for instances opened after a restart. Validated at startup. |
| `duckdb.sessionsPerDestination` | `PUBLISHER_DUCKDB_SESSIONS_PER_DESTINATION` | `--duckdb-sessions-per-destination <n>` |  | half the native worker pool (`8` under the Docker image's `UV_THREADPOOL_SIZE=16`), at least `1`, and at most `query.maxConcurrent` when that is above `0` | How many sessions each DuckLake storage destination keeps on its one DuckDB instance, so that many statements over the destination (a dashboard's stored reads) run at once instead of one after another. The sessions share the instance's `memory_limit`, `threads`, attach and lockdown. Environment connections keep their one session. `1` restores the behaviour before this setting: every statement over a destination waits for the one before it. **The ceiling is the native worker pool** (`UV_THREADPOOL_SIZE`, `GOMAXPROCS` or the CPUs, see [deployment.md](deployment.md#the-native-worker-pool)): every blocking DuckDB call in the process runs on it, so sessions beyond it only queue there. The default is half of it, so one busy destination leaves workers for the others, package sandboxes and builds. Once the boot load is done, the server warns if the sessions summed over every destination of every environment could exceed the pool (a ceiling: a destination joins its sessions as reads arrive), and again, at most every 10 minutes, when a destination added later raises that sum; never at `1`. **Catalog connections:** each running statement holds one Postgres backend of the destination's catalog, so a destination opens about `min(this, native pool) + 1` backends per worker at peak, and DuckDB's postgres extension keeps them open, idle, for 60 s after a burst. Size it against the catalog's `max_connections`, times workers, times destinations. **Memory:** statements that used to queue now run together within one `memory_limit`. The destination's limit is `duckdb.destinationMemoryLimit`, else an explicitly set `duckdb.memoryLimit`, else half the memory ceiling (when the general limit is derived), so heavy concurrent reads can exhaust it and fail with a DuckDB out-of-memory error; size the destination's limit before raising this. A destination edit drains the old generation's sessions while the new one serves, so up to twice this per destination for that time. **Interrupts:** a statement whose query times out or whose client goes away is interrupted on its own session (DuckDB's `interrupt()` on that session's native connection), which frees the session for the next read; a statement run with no abort signal still holds its session until it finishes, and reads picked onto that session wait behind it ([malloydata/malloy#3298](https://github.com/malloydata/malloy/issues/3298)). Read at startup; a positive integer. |
| `duckdb.destinationMemoryLimit` | `PUBLISHER_DUCKDB_DESTINATION_MEMORY_LIMIT` | `--duckdb-destination-memory-limit <value>` |  | `duckdb.memoryLimit` when it is set; when it is derived, half the memory ceiling | The `memory_limit` of each DuckLake storage destination's DuckDB instance, the one its pool of `duckdb.sessionsPerDestination` sessions serves stored reads on, as a flat DuckDB size (`2GB`). Unset, the destination takes `PUBLISHER_DUCKDB_MEMORY_LIMIT` like every other instance when the operator sets one; when that is derived from the memory ceiling (`duckdb.memoryLimit` unset), a destination may hold the whole DuckDB budget, half the ceiling, since the derived per-instance share is sized for a package sandbox and a destination serves and builds stored tables. Every other instance keeps the general value either way. **Why a separate value:** a served read over a large stored table needs far more than a package sandbox does, and DuckDB keeps the Parquet ranges it has read from object storage in an in-memory external file cache that lives inside this limit. When an aggregate does not fit, it spills to `duckdb.tempDirectory` and pushes those cached ranges out, so every later read fetches its columns again. Measured with DuckDB 1.5.5 reading a 45M-row Parquet file of 489 row groups over HTTP at 100 ms a request, 16 threads: at `768MB` a `COUNT(DISTINCT)` over 2M values spilled and every repeat read fetched all 490 ranges again (4.2–6.3 s each); at `2GB` nothing spilled and a repeat read fetched nothing (0.38–0.49 s), a distinct count over all 45M values included. Raising `PUBLISHER_DUCKDB_MEMORY_LIMIT` instead raises every instance, one sandbox per loaded package included. **Sizing:** it is per destination per environment, not per process: a worker serving K environments' stored reads holds K of these instances, and the external file cache keeps what it has read up to the limit, so budget K times this (`publisher_duckdb_instances{owner="destination"}` counts them). The sessions of one destination share the one limit, and a destination edit holds two instances while the old one drains. Set on the destination's instance before its lock, so a change takes effect for instances opened after a restart. No `off`: an unbounded destination would size itself from the container. Validated at startup. If `@malloydata/db-duckdb`'s internals changed shape, a destination's instance cannot be told apart from the rest: the server warns at startup that this setting is not applied, and the destination takes the general value. |
| `duckdb.destinationThreads` | `PUBLISHER_DUCKDB_DESTINATION_THREADS` | `--duckdb-destination-threads <n>` |  | `duckdb.threads` | The size of the thread pool of each DuckLake storage destination's DuckDB instance. Unset, the destination keeps the pool it opened with (`PUBLISHER_DUCKDB_THREADS`). **Why a separate value:** on a read from object storage the threads mostly wait on the network. DuckDB fetches a Parquet file with a byte-range request per row group and column, and the thread count bounds how many are in flight, so a first read of a column costs about (row groups ÷ threads) round trips. Measured with DuckDB 1.5.5 on a 489-row-group Parquet file over HTTP at 100 ms a request: a first read took 14.2 s at 4 threads and 4.2 s at 16, each 490 requests. Raising `PUBLISHER_DUCKDB_THREADS` instead raises every instance's pool, one per loaded package included, toward the process's thread limit. **Sizing:** count it into the thread budget as for `PUBLISHER_DUCKDB_THREADS`, once per destination per environment a worker serves. A `statement_usage` record of a statement on the destination reports this thread count. Set on the destination's instance before its lock, so a change takes effect for instances opened after a restart. An integer from 1 to 1024. If `@malloydata/db-duckdb`'s internals changed shape, a destination's instance cannot be told apart from the rest: the server warns at startup that this setting is not applied, and the destination takes the general value. |
| `duckdb.destinationCacheValidation` | `PUBLISHER_DUCKDB_DESTINATION_CACHE_VALIDATION` | `--duckdb-destination-cache-validation <value>` |  | DuckDB's default (`VALIDATE_ALL`) | DuckDB's `validate_external_file_cache` on each DuckLake storage destination's DuckDB instance. DuckDB keeps the Parquet ranges it has read in an in-memory external file cache, and by default checks that a cached file is unchanged before serving from it. That check is a request to object storage per file per statement, even when every range it needs is cached: measured with DuckDB 1.5.5 over HTTP at 100 ms a request, a fully cached repeat read took 0.38–0.49 s with it and 0.27–0.32 s without. `NO_VALIDATION` serves the cached ranges without that check, which is safe for a DuckLake data path: DuckLake never rewrites a data file in place, it writes new files under new names and records deletes in delete files. Leave it unset, or use `VALIDATE_REMOTE`, for a destination whose files anything else rewrites. Unset sends no statement, so DuckDB's own default applies. Set on the destination's instance before its lock, so a change takes effect for instances opened after a restart. If `@malloydata/db-duckdb`'s internals changed shape, a destination's instance cannot be told apart from the rest: the server warns at startup that this setting is not applied, and the destination takes the general value. |
| `duckdb.bulkDeallocationFlushThreshold` | `PUBLISHER_DUCKDB_BULK_DEALLOCATION_FLUSH_THRESHOLD` | `--duckdb-bulk-deallocation-flush-threshold <value>` |  | `64MB` | DuckDB's `allocator_bulk_deallocation_flush_threshold`, as a flat DuckDB size (`64MB`), set on every DuckDB instance Publisher opens as an instance option (package sandboxes and the other instances locked as they open included, and the metadata store), and on every session Publisher sets up before its lock. A flush from any instance purges every arena in the process. If `@malloydata/db-duckdb`'s internals changed shape, an instance locked as it opens keeps DuckDB's default, and the server warns at startup that instance sharing is off. When one release of DuckDB memory is larger than this, DuckDB hands the freed memory back to the operating system at once (`FlushAll`: it purges every allocator arena in the process and trims the system heap). **Why it matters:** on Linux DuckDB allocates through its bundled jemalloc, and `memory_limit` bounds only what DuckDB is holding, not what jemalloc keeps after DuckDB frees it. DuckDB returns that memory in three ways: its own worker threads flush when idle, this threshold, and jemalloc's background threads, which are off by default and switched off for the whole process whenever any DuckDB instance closes. A session that runs with one thread has no worker threads, so the first never happens, and DuckDB's default threshold of 512 MiB is rarely crossed by one release. Then every statement's freed hash tables stay resident and the process grows statement by statement past `memory_limit` until the kernel kills it, while DuckDB's own accounting (`duckdb_memory()`) stays under the limit. Measured with DuckDB 1.5.5 on Linux, a keyed replace of 8M rows into a 14M-row DuckLake table at `memory_limit` 2GB and one thread, in a 4 GiB container: at DuckDB's default 512 MiB and at 256MB the process was killed at 4 GiB (7.6 GiB when the container allowed it), and at 32MB, 64MB and 128MB it finished at 2.5 to 2.8 GiB in the same time, about 20 s (see [performance.md](performance.md#duckdb-memory-the-limit-and-the-process)). **Cost:** each flush is a system call that returns pages, which the next allocation faults back in; lower values flush more often, though from 32MB to 128MB the load's time did not change. macOS and Windows use the system allocator, where the setting has no effect. Validated at startup. |
| `duckdb.storageReadStats` | `PUBLISHER_DUCKDB_STORAGE_READ_STATS` | `--duckdb-storage-read-stats`, `--no-duckdb-storage-read-stats` |  | `true` | Every query an extract answers gets a `storageRead` block in its access record (see [access-record.md](access-record.md#storageread)): the HTTP requests it made, the bytes they fetched, and the Parquet row groups and files it read. An extract's statements run on sessions of its storage destination, and each destination's DuckDB instance logs its HTTP requests and Parquet row-group reads to an in-memory log, turned on before the instance is locked. After each statement, its result goes back at once; then, before the session is handed on, one statement on that session reads the query's rows back, and empties the log when no other read is on the instance. **Cost**, measured over a 366-row-group Parquet file over HTTP: reading back and emptying took 2.6 to 4.1 ms after the response, which the next statement on that session waits for and the caller does not. A full scan making 367 requests showed no difference within noise. A selective query was about 2.5 ms slower with the log on, because DuckDB writes a log row for every row group a scan considers, skipped ones included: the cost grows with the table's row groups (about 7 µs each), not with what the query reads. The log is emptied once it holds 20,000 rows (about 20 MB) even under overlapping reads, and a query that held a session while that happened records `storageReadUnavailable: "log_emptied"` rather than a short count. The access record's log line waits at most 2 seconds for the read. **The log holds each request's URL and headers, so a signed request's credentials** (an S3 `Authorization` signature, a session token), in the instance's memory only, readable by no caller or author SQL (see access-record.md). Off, nothing is logged or read, and the access record carries no `storageRead`. An extract's build event carries `storedTable` (its files and bytes) whatever this setting says: it is one catalog query on the build's own session. Read when a destination's DuckDB instance opens: a change takes effect on the next instance (a restart, or a destination edit). |
| `duckdb.tempDirectory` | `PUBLISHER_DUCKDB_TEMP_DIRECTORY` | `--duckdb-temp-directory <value>` |  | _unset_ | Where DuckDB spills. A materialization build overrides this with its own disposable working directory (unique per build, removed with the build); every other session and instance uses this. Unset leaves DuckDB's default of `.tmp` relative to the process working directory, whose default `max_temp_directory_size` is 90% of whatever filesystem that lands on — on a container with no ephemeral-storage limit, the node's shared disk. Created at startup if missing, since `SET temp_directory` accepts a path that does not exist and only fails at the first spill. Unlike the memory limit there is no `off` sentinel, because a directory named `off` is a legal path. An extract's build pushes its SQL to the origin warehouse and streams the result into the destination with nothing to spill. Local compute, and so spill, is the serve path. |
| `duckdb.streamStallTimeoutMs` | `PUBLISHER_DUCKDB_STREAM_STALL_TIMEOUT_MS` | `--duckdb-stream-stall-timeout-ms <n>` |  | `600000` (10 min) | A watchdog on every streamed DuckDB read: a raw SQL query, an extract build staging a DuckDB origin, a materialization build's read. When one fetch of the stream's next rows returns nothing for this long, the statement is interrupted through DuckDB's own interrupt, it fails with a 503 `DUCKDB_STREAM_STALLED` that a caller retries (a build reports it `retryable`), and its connection serves the next statement. **Why:** DuckDB can spin forever inside a streaming fetch, holding the connection so every later statement on it queues behind; measured on DuckDB 1.5.5 at about 2 in 12,000 streams of 300,000 rows under a 1-CPU quota, and none at 4 CPUs. DuckDB 2.0 made it rarer without fixing it (duckdb#27721, open). **What it cannot end:** DuckDB reads the interrupt only in its simple stream buffer. A stream it serves through its batched buffer (an order-preserving plan whose sources support a batch index, on an instance with more than one thread, such as an extract's staged read at the default `duckdb.threads` on a host with several CPUs) does not end on the interrupt, so a stall there still holds the connection until DuckDB fixes it upstream. At one thread, the default on a one-CPU host, every stream uses the simple buffer. **What it times:** each fetch on its own, so a slow stream that keeps returning rows is never cut. A blocking step (a sort, an aggregate, a join's build) finishes when the statement starts, before any fetch; but the plan's last step, a scan and its filter, runs during the fetches, so a selective scan of a large remote table can go minutes between rows. That is why the default is generous. Bounded by time because DuckDB exposes no progress for a streaming result. Read at each fetch; an integer from 0 to 2147483647 (about 24.8 days, the longest timer the runtime keeps). |
| `ducklake.rowGroupSizeBytes` | `PUBLISHER_DUCKLAKE_ROW_GROUP_SIZE_BYTES` | `--ducklake-row-group-size-bytes <value>` |  | _unset_ | Bytes DuckLake buffers per Parquet row group before flushing, applied as a **catalog** option on each writable lake at attach. Unset issues nothing and leaves DuckLake's default of 122,880 ROWS. A DuckLake write buffers a whole row group per COLUMN, so its memory is driven by the table's width rather than its row count, and `PUBLISHER_DUCKDB_MEMORY_LIMIT` does not bound it — those buffers sit outside the buffer manager, so a low limit and a large row group OOM together. Measured on a 72-column, 5M-row write, sampling cgroup `memory.stat` anon: 2772 MiB at the default, 1530 MiB at `64MB`, 1006 MiB at `16MB`. Bytes rather than a row count because one row count cannot suit a 9-column and a 110-column table at once; the byte form derives rows-per-group from the data actually buffered, so it tracks width with nobody estimating it. Smaller is not free: more row groups cost Parquet metadata and read-side pruning quality, and the read cost has not been measured here. Requires `preserve_insertion_order=false`, which Publisher sets on the attaching session — DuckLake plans its copy parallel unconditionally and does not honour insertion order regardless (measured: 15 adjacent inversions per 1.5M rows with it on, 10 with it off), so the guarantee being waived is not one that was being provided. Written to `ducklake_metadata`, so it outlives the connection and is seen by every writer of that lake; skipped on a read-only attach. A catalog that refuses the option is logged and attaches anyway. Validated at startup. |
| `ducklake.targetFileSizeBytes` | `PUBLISHER_DUCKLAKE_TARGET_FILE_SIZE_BYTES` | `--ducklake-target-file-size-bytes <value>` |  | _unset_ | Bytes DuckLake writes into one Parquet file before rotating to the next, applied as a **catalog** option on each writable lake at attach. Unset issues nothing and leaves DuckLake's own default of roughly 512MB. A separate term from `PUBLISHER_DUCKLAKE_ROW_GROUP_SIZE_BYTES`, not a replacement: that bounds the per-column buffer _within_ a file, this bounds how much of the file stays resident. Writing to object storage, DuckDB copies each multipart part into a buffer it allocates itself and holds it until the file completes, so a file's bytes are resident however they are grouped inside it — and `PUBLISHER_DUCKDB_MEMORY_LIMIT` bounds neither, since both sit outside the buffer manager. The same write to a local path streams and shows none of this, so the cost is invisible to testing that does not target a cloud destination. Measured on a 72-column, 20M-row DuckLake write to GCS, all cells in one batch: 650 MiB at DuckLake's default, 550 MiB at `512MB`, 373 MiB at `256MB`, 262 MiB at `128MB`, 255 MiB at `64MB`. **Pick the largest value that clears your memory ceiling, not the smallest** — memory is the only axis where smaller wins and it stops improving below ~`128MB`, while write throughput, full-scan time and catalog size all get worse (a full scan measured 13.0s at `512MB` against 21.6s at `64MB`; the catalog holds one row per file per column, in a database every writer of that lake shares). Where sources carry a required equality filter, scan time is the least binding of the three: a selective lookup ran in 17–63 ms at every size tested. Unlike the row-group bound it does **not** require `preserve_insertion_order=false`, and the order the two are applied in does not matter. Written to `ducklake_metadata`, so it outlives the connection and is seen by every writer of that lake; skipped on a read-only attach. **Unsetting this variable does not revert it** — the last value written stays in the catalog; to change it back, run `CALL <lake>.set_option('target_file_size', '<value>')` against the catalog. A catalog that refuses the option is logged and attaches anyway. Validated at startup. |
| `store.onUnusable` | `PUBLISHER_STORE_ON_UNUSABLE` | `--store-on-unusable <value>` |  | `refuse` | `refuse` or `recreate`: what a boot does with a `publisher.db` it cannot use. That is one the migration runner refuses (`PUBLISHER_STORE_TOO_NEW`, `PUBLISHER_STORE_MIGRATION_CHANGED`, `PUBLISHER_STORE_SCHEMA_MISMATCH`, see [migrations.md](migrations.md)), or one DuckDB cannot read (`PUBLISHER_STORE_UNREADABLE`: not a database file, cut short, a block or a log entry that fails its check). `refuse` fails startup: it prints `PUBLISHER_INIT_FAILED` with the reason and the ways to recover (run the release that migrated the store, restore a backup, `store.onUnusable=recreate`, or `--initialize-storage`, as fits the reason), and stays up, not ready (readiness 503, liveness 200, `/status` `initError`), as before. The refusal itself writes nothing, but a `PUBLISHER_STORE_SCHEMA_MISMATCH` comes after this release has applied the migrations the store lacked, and those stay applied. `recreate` logs why the store is unusable, then sets aside `publisher.db`, its `.wal` and the entries of `publisher_data/` under `<root>/.unusable/<time>/` (`publisher_data/` itself stays, since it can be a mount point) and starts on an empty store, booting from the config as a first boot does. It logs `store_recreated` at `warn` and counts `publisher_store_recreations_total{reason}`. It acts on a store too new for this release (a rollback) and on one DuckDB cannot read; a changed migration or a schema mismatch fail startup under either setting, because they mean this release's migrations disagree with the store and recreating would hide a broken release. Setting a store aside is journalled first, so a boot that stops partway is finished by the next one, before any store opens, whatever this setting says by then; a journal that cannot be read, or that names no existing folder, stops the boot with nothing moved (`store_set_aside_journal_unusable`), for an operator to put the files back. Older set-aside stores are removed once the new one is whole. One set-aside runs at a time per root, serialized by DuckDB's lock on `<root>/.unusable.lock`, a small file that stays; the lock is released when its holder exits, however it exits. **Everything created through the API is gone from the running server** (environments, connections, packages, versions, runs), so use it only where the store is a projection an orchestrator rebuilds, such as a worker pool whose control plane places packages again. A standalone server's store is the state of record: keep `refuse`. The set-aside store keeps what the live one held, connection credentials included, so delete `.unusable/` once it has been looked at. It never sets aside a store another process holds, has put at the root since the failed open, or is setting aside; the boot refuses as under `refuse`, logging `store_recreate_refused`. A store another process has locked, a permission error, a full disk or memory are not an unusable store: they fail the boot as before. Any other value fails startup. |
| `store.backend` | `PUBLISHER_STORE_BACKEND` | `--store-backend <value>` |  | `duckdb` | `duckdb` (the default) or `postgres`: where the store's records (environments, connections, packages, versions, runs, the theme) live. `duckdb` keeps them in `publisher.db` under the server root, as before, and ignores `store.postgresUrl` if it is set, with a `store_postgres_url_ignored` warning at boot. `postgres` keeps them in the database `store.postgresUrl` names, and startup fails if that is not set. The switch is explicit so that setting a URL alone never moves where the records live. It moves no records: each backend keeps its own, and a server root is meant for one backend for its life (see [local-state.md](local-state.md)). Any other value fails startup. |
| `store.postgresUrl` | `PUBLISHER_STORE_POSTGRES_URL` |  |  | _unset_ | Used only with `store.backend=postgres`, which startup refuses without it; with `store.backend=duckdb` (the default) it is ignored, with a warning. A `postgres://` URL keeps the store's records in that Postgres database instead of `publisher.db`, in the connecting role's default schema: the same tables and migrations, recorded in its own `schema_migrations`. One backend at a time; nothing is written to both. What is rebuilt from the models (the search index, embeddings, dimension values) stays in `publisher.db` either way, and package files stay under `publisher_data/`. The role needs to create tables in its default schema, and briefly a scratch schema, which the startup shape check builds and drops. Give it a schema of its own: the tables have common names (`packages`, `connections`, `schema_migrations`), and a boot refuses a schema whose `schema_migrations` is another tool's. One Publisher process per store, enforced by a lock on the store: a second process waits, not ready, until the first stops. While the server cannot reach it, readiness fails with `POSTGRES_STORE_UNREACHABLE` and passes again once it answers; liveness stays 200. A secret, so it has no flag. See [local-state.md](local-state.md). |
| `materialize.simulate` | `PUBLISHER_MATERIALIZE_SIMULATE` | `--materialize-simulate`, `--no-materialize-simulate` |  | `false` | Simulated materialization, an authoring mode for a local watch-mode server: it plans, simulates the build of, and serves through the real router every materialized source of the packages watch mode mounts in place, over tables that are never created, with rows coming back live: the path report, the summary, the `/status` digest, the access record and the metrics say `mode: simulated`, and each item's facts say what is exact, predicted or knowable only on the host. A stored source on a `publisher` proxy is planned, in an unversioned package, as the type of the host connection it stands for, with the host's stats. While it is on, the server makes no materialization write on any path. Every write route answers 409 `SIMULATION_ACTIVE`: creating a materialization (REST, the CLI and the scheduler), deleting one, dropping a materialized table, a storage destination's table drop and file cleanup, every admin catalog write, deleting or archiving a version, deleting a package that has versions, deleting an environment, changing watch mode at runtime, and binding a manifest (`PATCH …/packages/{pkg}` with a `manifestLocation`, `PUT …/versions/{v}/manifest`). The scheduler does not start and the reclaimer is skipped. No host manifest is bound and no table from this server's run store is rebound: a package or version with a `manifestLocation` serves live with a `simulation-manifest-bound` warning, and its manifest is never fetched. A storage destination entry of type `publisher` is accepted, but no lookup of a destination by name finds it and nothing queries through it. Startup fails (`PUBLISHER_INIT_FAILED`) with it on and `frozenConfig` on, or with no watched environment (`--watch-env`). A variable or flag only: a config file can travel between servers, so the file cannot turn it on. See [materialization.md](materialization.md#simulated-materialization). |
| `materialization.schedulerEnabled` | `PUBLISHER_MATERIALIZATION_SCHEDULER_ENABLED` | `--materialization-scheduler-enabled`, `--no-materialization-scheduler-enabled` | `PUBLISHER_LOCAL_MATERIALIZATION_SCHEDULER` | `false` | Opt-in: enable the standalone materialization scheduler, which fires each loaded package's `materialization.schedule` cron, and each published package version's (see [package-versions.md](package-versions.md#materializations)), so a self-hosted Publisher rebuilds on a cadence with no control plane. **Never set this on a control-plane-driven (orchestrated) worker** — it is the primary guard against double-driving refresh. See [materialization.md](materialization.md). |
| `materialization.schedulerIntervalMs` | `PUBLISHER_MATERIALIZATION_SCHEDULER_INTERVAL_MS` | `--materialization-scheduler-interval-ms <n>` |  | `60000` (1 min) | How often the scheduler sweeps for due schedules, in ms. Minimum `1000`. Only read when the scheduler is enabled. |
| `materialization.runTimeoutSeconds` | `PUBLISHER_MATERIALIZATION_RUN_TIMEOUT_SECONDS` | `--materialization-run-timeout-seconds <n>` |  | `0` | A deadline on the whole of every materialization run in this process, scheduled, on demand or host-instructed, from the moment it starts building. A run still running at it is aborted as `POST …/materializations/{id}?action=cancel` aborts one, but records `FAILED`, not `CANCELLED` (nobody stopped it), with `error` `Timed out: the run passed materialization.runTimeoutSeconds`, `metadata.errorCode: "RUN_TIMED_OUT"`, `metadata.timedOut: true` and `metadata.errorRetryable: false`, logging `materialization.run.timed_out` at `warn`. A scheduled run's retry is its schedule's next occurrence, and it counts toward the schedule's failure streak. As with a stop, a statement that does not honour the abort runs on until it ends, and the run keeps its slot until it unwinds. `0`, the default, sets none: a run is bounded only by each statement's own timeout (`sessions.buildStatementTimeoutMs` and the drivers'). Read as each run starts. |
| `materialization.schedulerMaxRuns` | `PUBLISHER_MATERIALIZATION_SCHEDULER_MAX_RUNS` | `--materialization-scheduler-max-runs <n>` |  | `4` | The most runs the standalone scheduler's own fires hold in flight at once, across every environment and package of this server, counted from each fire's create until its run settles. A schedule that comes due at the cap is not dropped: it stays due, with every instant that passes meanwhile coalesced into one fire, and the due schedules fire most overdue first as runs settle. Its first hold logs `materialization.schedule.skipped` with `reason: "at_capacity"` at `info`, and a wait past one sweep interval logs it once at `warn`, with `waitedMs`. It counts only runs the scheduler started: a run started through the API, the CLI or a host is never held back and is not counted. It changes when a scheduled run starts, never what it builds. Per-connection pacing is the session broker's (`sessions.buildPoolSize`). `0` turns the cap off. Only read when the scheduler is enabled. |
| `materialization.resumeOnBoot` | `PUBLISHER_MATERIALIZATION_RESUME_ON_BOOT` | `--materialization-resume-on-boot`, `--no-materialization-resume-on-boot` |  | `true` | On (the default), a standalone run that a crash, a `SIGKILL` or a shutdown interrupted (`RUN_INTERRUPTED`), and that recorded the tables it builds, is resumed once its package next loads: a new run, linked to it both ways (`metadata.resumeOf` on the new run, `metadata.resumedBy` on the interrupted one), keeps each table the interrupted run had already swapped into place (`reused: "resumed"` on its entry), and builds the rest. A run is resumed at most once: a resumed run that is interrupted in turn is recorded `RUN_INTERRUPTED_REPEATEDLY`, not retryable, and is not resumed. A host-instructed run is never resumed: its host sends the instruction again. Off, an interrupted run stays `FAILED`, retryable, as before 0.28.0. See [local-state.md](local-state.md#a-run-resumed-on-boot). |
| `allow.proxyConnections` | `PUBLISHER_ALLOW_PROXY_CONNECTIONS` | `--allow-proxy-connections`, `--no-allow-proxy-connections` |  | `false` | Set to `true` to allow `publisher`-type proxy connections (Publisher-to-Publisher). See [connections.md](connections.md). |
| `allow.duckdbSetupSql` | `PUBLISHER_ALLOW_DUCKDB_SETUP_SQL` | `--allow-duckdb-setup-sql`, `--no-allow-duckdb-setup-sql` |  | `false` | Set to `true` to let environment-level `duckdb` connections carry `setupSQL`. Unset, a connection with `setupSQL` is refused at config load, on create and update, and by the connection test. `setupSQL` runs arbitrary DuckDB statements on the server, including writing host files and loading extensions, so enable it only where the people who author connections are trusted with the host. Refused under `PUBLISHER_DUCKDB_EXTENSION_FETCH_POLICY=local-only` either way. Same boolean spellings as `PUBLISHER_ALLOW_UNVERIFIED_SSH_HOST_KEY`; any other value fails config load. |
| `allow.unverifiedSshHostKey` | `PUBLISHER_ALLOW_UNVERIFIED_SSH_HOST_KEY` | `--allow-unverified-ssh-host-key`, `--no-allow-unverified-ssh-host-key` |  | `false` | Set to `true` to let an SSH-proxy connection whose `ssh.hostKey` is not pinned connect anyway, logging a warning each time. Unset, such a tunnel is refused, because an unverified host key means a MITM on the publisher-to-bastion hop cannot be detected. Accepts the same spellings as every other boolean here -- `true`, `1`, `yes`, `on`, case-insensitive and trimmed. Any other value fails config load rather than opting in silently. See [connections.md](connections.md). |
| `allow.s3CredentialChain` | `PUBLISHER_ALLOW_S3_CREDENTIAL_CHAIN` | `--allow-s3-credential-chain <value>` | `S3_CREDENTIAL_CHAIN_POLICY` | `any` | Where an S3 connection or attachment may use `provider: credential_chain`, which makes DuckDB resolve the **host's own** credentials (an EKS pod's IRSA role, an EC2 instance profile) instead of a configured key pair. `any`: allowed everywhere. `destinations-only`: allowed on a [storage destination](connections.md#storage-destinations) and on an admin-API catalog, and refused on an environment connection or attachment, which an author may supply. A destination is declared by whoever writes the environment (its config file, or `storageDestinations` on `POST`/`PATCH /environments`), so under this policy keep those writes to operators. `off`: refused everywhere. A refused config fails at load, on create and update, and by the connection test, with an error naming the policy. Any other value fails startup. |
| `allow.azureCredentialChain` | `PUBLISHER_ALLOW_AZURE_CREDENTIAL_CHAIN` | `--allow-azure-credential-chain <value>` |  | `any` | Where a DuckLake catalog's Azure storage (`storage.azureConnection`) may use `provider: credential_chain`, which makes DuckDB sign as the **host's own** Azure identity (an AKS pod's workload identity, a managed identity, an `AZURE_*` service principal in the environment) instead of a configured service principal. The same three values as `allow.s3CredentialChain`: `any`, allowed everywhere; `destinations-only`, allowed on a [storage destination](connections.md#storage-destinations) and on an admin-API catalog, and refused on an environment connection, which an author may supply; `off`, refused everywhere. A refused config fails at load, on create and update, and by the connection test, with an error naming the policy. Any other value fails startup. |
| `auth.bearerTokens` | `PUBLISHER_AUTH_BEARER_TOKENS` |  |  | _unset_ | Opt-in authentication on every listener. Set, each request to the REST API (the Console, data apps and `/metrics` included), the MCP endpoint and the admin API must carry the token, as `Authorization: Bearer <token>` or as `X-Publisher-Auth: <token>` (for a gateway that already puts the end user's own credential in `Authorization`; either header with a valid token passes), compared in constant time, or it is answered `401` with `reason: UNAUTHENTICATED` and a `WWW-Authenticate: Bearer` header. Exempt: `GET /health`, `/health/liveness`, `/health/readiness` on each listener, CORS preflights on the REST and MCP ports, and `/metrics` when `auth.metricsOpen` is on. `GET /api/v0/status` on the REST port answers a request that sends neither header with only `operationalState` and `redacted: true`, and one that sends either header the whole body if a token matches, `401` if not. `GET /health/readiness?strict=true` names what failed to load only to a request with a valid token. The normal state is one token, set on every caller before it is set here; a second, separated by a comma, is only for while one rotates: add the new one, move callers to it, then remove the old. Each token is at least 16 characters of letters, digits and `-._~+/`, optionally ending in `=`; anything else fails startup. Unset, the default, nothing changes. It authenticates the caller in front of Publisher (a gateway, a control plane, an agent's MCP client), not end users. A browser cannot add the header itself, so the Console and data apps work only through a proxy or gateway that adds it. A secret, so it has no flag, and in the file it must be a whole `${VAR}` reference. See [security-posture.md](security-posture.md#bearer-token-authentication). |
| `auth.metricsOpen` | `PUBLISHER_AUTH_METRICS_OPEN` | `--auth-metrics-open`, `--no-auth-metrics-open` |  | `false` | With `auth.bearerTokens` set, `/metrics` (on the REST port, and on the admin port where it serves one) needs a token like every other route. Set this to `true` to leave it open, for a scraper that cannot send a header; the metrics carry counts and timings, and route and environment names as labels. Ignored while `auth.bearerTokens` is unset. |
| `authorize.bypassSecret` | `PUBLISHER_AUTHORIZE_BYPASS_SECRET` |  | `PUBLISHER_BYPASS_AUTHORIZE_SECRET` | _unset_ | A secret that, sent in the `x-publisher-bypass-authorize` header, skips `#(authorize)` gates for that request. Unset, the header does nothing. See [authorize-bypass-deployment.md](authorize-bypass-deployment.md). |
| `authorize.bypassSecretPrevious` | `PUBLISHER_AUTHORIZE_BYPASS_SECRET_PREVIOUS` |  |  | _unset_ | Accepted in the `x-publisher-bypass-authorize` header as well as `authorize.bypassSecret`, so the secret can rotate without a window where callers and servers disagree. Set it to the old secret, set `authorize.bypassSecret` to the new one, move callers to the new one, then unset it. Ignored while `authorize.bypassSecret` is unset. Each request it admits counts in `publisher_authorize_bypass_previous_secret_total`. See [authorize-bypass-deployment.md](authorize-bypass-deployment.md#rotating-the-secret). |
| `logging.level` | `PUBLISHER_LOGGING_LEVEL` | `--logging-level <value>` | `LOG_LEVEL` | `debug` | One of `error`, `warn`, `info`, `verbose`, `debug`, `silly`. |
| `logging.responseBodiesEnabled` | `PUBLISHER_LOGGING_RESPONSE_BODIES_ENABLED` | `--logging-response-bodies-enabled`, `--no-logging-response-bodies-enabled` | `DISABLE_RESPONSE_LOGGING` | `true` | Whether response bodies are logged. The deprecated `DISABLE_RESPONSE_LOGGING` says the opposite: `DISABLE_RESPONSE_LOGGING=true` (or `1`) is `false` here. |
| `tracing.sqlStatementsEnabled` | `PUBLISHER_TRACING_SQL_STATEMENTS_ENABLED` | `--tracing-sql-statements-enabled`, `--no-tracing-sql-statements-enabled` |  | `false` | Whether the spans OpenTelemetry's database client instrumentations make (`pg`, `mysql2`, `tedious` and the others in the auto set) keep the statement they ran, as `db.query.text` (or `db.statement`). Off by default: spans carry no SQL statement text unless this is on. Off, a database span's error text is reduced to the error's code, since a driver's message can quote the statement's values, and its name to the SQL operation. On, the statement and the driver's error text are kept, masked as a log line's are. Either way, spans carry no query parameter values. Only matters with `OTEL_EXPORTER_OTLP_ENDPOINT` set. See [Core operation metrics, logs and traces](configuration.md#core-operation-metrics-logs-and-traces). |
| `shutdown.drainDurationSeconds` | `PUBLISHER_SHUTDOWN_DRAIN_DURATION_SECONDS` | `--shutdown-drain-duration-seconds <n>` | `SHUTDOWN_DRAIN_DURATION_SECONDS`, `--shutdown_drain_duration_seconds` | `0` | After SIGTERM (or Ctrl+C: SIGINT, and SIGBREAK on Windows), how long to keep serving in-flight and new requests (readiness reports not-ready immediately) before the server starts refusing new traffic. |
| `shutdown.runDrainSeconds` | `PUBLISHER_SHUTDOWN_RUN_DRAIN_SECONDS` | `--shutdown-run-drain-seconds <n>` |  | `0` | On SIGTERM or Ctrl+C (or any graceful shutdown), how long to wait for the materialization runs in flight in this process to finish on their own before interrupting them (see `shutdown.runCancelSeconds`). The wait starts as the shutdown begins and ends early once no run is left. `0`, the default, interrupts them at once. A run that finishes in time commits as usual. Size `terminationGracePeriodSeconds` (Kubernetes) or `--stop-timeout` (Docker) above the longer of `shutdown.drainDurationSeconds` and this plus `shutdown.runCancelSeconds`, plus `shutdown.gracefulCloseTimeoutSeconds`: the runs' waits begin with the shutdown and run beside the listeners' drain, and the graceful-close wait follows both, or the process is killed first. See [local-state.md](local-state.md#a-run-and-a-shutdown). |
| `shutdown.runCancelSeconds` | `PUBLISHER_SHUTDOWN_RUN_CANCEL_SECONDS` | `--shutdown-run-cancel-seconds <n>` |  | `10` | On SIGTERM or Ctrl+C (or any graceful shutdown), once `shutdown.runDrainSeconds` has passed, every materialization run still in flight in this process is aborted as a stop is, so its warehouse statement is cancelled where the driver can (a BigQuery job's cancel, a Postgres cancel, a DuckDB interrupt), and the shutdown waits up to this long for the runs to unwind before it closes Publisher's store. Each run that unwinds records `FAILED` with `Interrupted: the server shut down`, `metadata.errorCode` `RUN_INTERRUPTED` and `metadata.errorRetryable` `true`. A run still unwinding when the wait ends (a statement that ignores its cancel) is left active, and the next boot fails it the same way. `0` aborts the runs and does not wait. See [local-state.md](local-state.md#a-run-and-a-shutdown). |
| `shutdown.gracefulCloseTimeoutSeconds` | `PUBLISHER_SHUTDOWN_GRACEFUL_CLOSE_TIMEOUT_SECONDS` | `--shutdown-graceful-close-timeout-seconds <n>` | `SHUTDOWN_GRACEFUL_CLOSE_TIMEOUT_SECONDS`, `--shutdown_graceful_close_timeout_seconds` | `0` | Time to wait for in-flight requests to drain before forcing close. |
| `retrieval.llm.provider` | `PUBLISHER_RETRIEVAL_LLM_PROVIDER` | `--retrieval-llm-provider <value>` |  | _unset_ (LLM features off) | Which provider serves the chat model behind index-time keyphrases and source summaries. Unset: every LLM feature is off. It decides which other `retrieval.llm` fields apply: `openai-compatible` needs `baseUrl`, `vertex` needs `projectId` and `location`, and every keyed provider needs `retrieval.llm.apiKey`. The block is assembled from every source and then checked as one, so a variable that changes the provider is checked against the file's other fields. See "Providers and the retrieval settings" below. |
| `retrieval.llm.model` | `PUBLISHER_RETRIEVAL_LLM_MODEL` | `--retrieval-llm-model <value>` |  | _unset_ | Chat model name; required with a provider. |
| `retrieval.llm.baseUrl` | `PUBLISHER_RETRIEVAL_LLM_BASE_URL` | `--retrieval-llm-base-url <value>` |  | the provider's | Base URL of the chat API; required for openai-compatible, else the provider's. |
| `retrieval.llm.projectId` | `PUBLISHER_RETRIEVAL_LLM_PROJECT_ID` | `--retrieval-llm-project-id <value>` |  | _unset_ | Google Cloud project of a vertex chat model. |
| `retrieval.llm.location` | `PUBLISHER_RETRIEVAL_LLM_LOCATION` | `--retrieval-llm-location <value>` |  | _unset_ | Google Cloud region of a vertex chat model. |
| `retrieval.llm.timeoutMs` | `PUBLISHER_RETRIEVAL_LLM_TIMEOUT_MS` | `--retrieval-llm-timeout-ms <n>` |  | `30000` with a provider | Milliseconds one chat call may take. A get_context judge attempt gets a fifth of it, at least 6 s and at most this. |
| `retrieval.llm.concurrency` | `PUBLISHER_RETRIEVAL_LLM_CONCURRENCY` | `--retrieval-llm-concurrency <n>` |  | `4` with a provider | Chat calls in flight at once, counted per `get_context` call and per index build: two running together each get this many. |
| `retrieval.llm.maxCallsPerSync` | `PUBLISHER_RETRIEVAL_LLM_MAX_CALLS_PER_SYNC` | `--retrieval-llm-max-calls-per-sync <n>` |  | `300` with a provider | Most chat calls one index build may make; the spend ceiling. |
| `retrieval.llm.maxCallsPerRequest` | `PUBLISHER_RETRIEVAL_LLM_MAX_CALLS_PER_REQUEST` | `--retrieval-llm-max-calls-per-request <n>` |  | `20` with a provider | Most chat requests one get_context request may send; a judge call past it is not sent, and that source is served its top search matches, unchecked. |
| `retrieval.embedding.provider` | `PUBLISHER_RETRIEVAL_EMBEDDING_PROVIDER` | `--retrieval-embedding-provider <value>` |  | _unset_ (OpenAI-compatible) | Which provider serves embeddings. Unset: an OpenAI-compatible endpoint, set by `retrieval.embedding.baseUrl` and the rest. It decides which other `retrieval.embedding` fields apply: every provider but `openai` needs `model`, `openai-compatible` needs `baseUrl`, and `vertex` needs `projectId` and `location`. A `google` or `vertex` provider never reads `PUBLISHER_RETRIEVAL_EMBEDDING_MODEL`, `PUBLISHER_RETRIEVAL_EMBEDDING_BASE_URL` or `PUBLISHER_RETRIEVAL_EMBEDDING_DIMENSIONS`, which were only ever the OpenAI-compatible provider's. |
| `retrieval.embedding.projectId` | `PUBLISHER_RETRIEVAL_EMBEDDING_PROJECT_ID` | `--retrieval-embedding-project-id <value>` |  | _unset_ | Google Cloud project of a vertex embedding model. |
| `retrieval.embedding.location` | `PUBLISHER_RETRIEVAL_EMBEDDING_LOCATION` | `--retrieval-embedding-location <value>` |  | _unset_ | Google Cloud region of a vertex embedding model. |
| `retrieval.embedding.queryPrefix` | `PUBLISHER_RETRIEVAL_EMBEDDING_QUERY_PREFIX` | `--retrieval-embedding-query-prefix <value>` |  | empty | Text put before a search query, as written (spaces included). |
| `retrieval.embedding.documentPrefix` | `PUBLISHER_RETRIEVAL_EMBEDDING_DOCUMENT_PREFIX` | `--retrieval-embedding-document-prefix <value>` |  | empty | Text put before indexed text, as written; a change re-embeds every package. |
| `retrieval.embedding.timeoutMs` | `PUBLISHER_RETRIEVAL_EMBEDDING_TIMEOUT_MS` | `--retrieval-embedding-timeout-ms <n>` |  | `30000` | Per-attempt deadline of one bulk embedding request of up to 256 rows, for the package index and the connection-schema index. Raise it for a slow or shared embedding server, such as a local model on CPU. The connection-schema index embeds inside the first `search_database_schema` call for a schema (and again after a schema change or a restart), without retries, so a higher value also lets that call wait longer before it ranks lexically. A search query's embedding keeps its 5 s limit. |
| `retrieval.dimensionValues.enabled` | `PUBLISHER_RETRIEVAL_DIMENSION_VALUES_ENABLED` | `--retrieval-dimension-values-enabled`, `--no-retrieval-dimension-values-enabled` |  | `true` | Value search: off reads no #(index) value and answers a dimensional_value target with "No index". |
| `retrieval.embedding.apiKey` | `PUBLISHER_RETRIEVAL_EMBEDDING_API_KEY` |  | `EMBEDDING_API_KEY` | _unset_ | Turns on embedding closeness in `get_context`'s search, and embedding ranking in `search_database_schema` (see below). Sent as a bearer token to the embedding endpoint. Unset: `get_context` ranks by keyword and stored values only. Must be set explicitly; an ambient `OPENAI_API_KEY` is deliberately not read. See "How get_context searches" below. |
| `retrieval.embedding.model` | `PUBLISHER_RETRIEVAL_EMBEDDING_MODEL` | `--retrieval-embedding-model <value>` | `EMBEDDING_MODEL` | `text-embedding-3-small` for OpenAI | Embedding model name sent to the endpoint. Precedence is the same as for every setting: a flag, then a variable, then `retrieval.embedding.model` in `publisher.config.json`. |
| `retrieval.embedding.baseUrl` | `PUBLISHER_RETRIEVAL_EMBEDDING_BASE_URL` | `--retrieval-embedding-base-url <value>` | `EMBEDDING_API_BASE` | the provider's, else `https://api.openai.com/v1` | Base URL of an OpenAI-compatible embeddings API (`POST <base>/embeddings`). Point at any compatible endpoint (e.g. a local Ollama or vLLM server). Precedence is the same as for every setting: a flag, then a variable, then `retrieval.embedding.baseUrl` in `publisher.config.json`. |
| `retrieval.embedding.dimensions` | `PUBLISHER_RETRIEVAL_EMBEDDING_DIMENSIONS` | `--retrieval-embedding-dimensions <n>` | `EMBEDDING_DIMENSIONS` | _unset_ | Optional `dimensions` request parameter (e.g. `512` to shrink `text-embedding-3-small` vectors). When unset the parameter is omitted, which suits providers that do not support it. Precedence is the same as for every setting: a flag, then a variable, then `retrieval.embedding.dimensions` in `publisher.config.json`. |
| `retrieval.embedding.minSimilarity` | `PUBLISHER_RETRIEVAL_EMBEDDING_MIN_SIMILARITY` | `--retrieval-embedding-min-similarity <n>` | `EMBEDDING_MIN_SIMILARITY` | `0.2` | Cosine-similarity floor a table must clear to be returned by `search_database_schema`. `get_context` has no floor. Tunable because cosine similarity is not calibrated across embedding models, so the right floor belongs to the endpoint you point at, not to Publisher. Must be in `[0, 1)`; `0` disables the floor, and an out-of-range or non-numeric value is a startup error rather than a silent clamp. |
| `retrieval.embedding.connectionSchemaIndexingEnabled` | `PUBLISHER_RETRIEVAL_EMBEDDING_CONNECTION_SCHEMA_INDEXING_ENABLED` | `--retrieval-embedding-connection-schema-indexing-enabled`, `--no-retrieval-embedding-connection-schema-indexing-enabled` | `EMBEDDING_INDEX_CONNECTION_SCHEMA` | `false` | Allows `search_database_schema` to send a connection's schema name, table names, column names and column types, plus the agent's search text, to the embedding endpoint for semantic ranking. Never row values. A second switch on top of `PUBLISHER_RETRIEVAL_EMBEDDING_API_KEY`, which alone covers only your own model text; unset, schema search still works and ranks lexically. Accepts `1`/`true`/`yes`/`on` and `0`/`false`/`no`/`off`. It is read when the tool is called, not at startup, so an unrecognised value does not stop the server: the tool logs a warning and ranks lexically for that call. See "Semantic ranking for search_database_schema" below. |
| `retrieval.embedding.credentialFile` | `PUBLISHER_RETRIEVAL_EMBEDDING_CREDENTIAL_FILE` | `--retrieval-embedding-credential-file <value>` |  | _unset_ | Path to a JSON file that holds the embedding provider's credential, for a key that arrives after startup or rotates (a mounted secret, say). Publisher checks the file's modification time, size and inode at each embedding call and reads it again when one changed, so a file replaced by an atomic rename is always seen. Its `apiKey` wins over `retrieval.embedding.apiKey`, its `baseUrl` over `retrieval.embedding.baseUrl`, and its `headers` are sent on every embedding request. `"apiKey": null` with a `reason` means no key for now. Not read for a `vertex` provider. Unset: the key comes from `retrieval.embedding.apiKey` as before. See "Credentials from a file" below. |
| `retrieval.llm.credentialFile` | `PUBLISHER_RETRIEVAL_LLM_CREDENTIAL_FILE` | `--retrieval-llm-credential-file <value>` |  | _unset_ | Path to a JSON file that holds the retrieval LLM's credential, in the same format as `retrieval.embedding.credentialFile` (both may name one file). Its modification time, size and inode are checked at each chat call, and it is read again when one changed. Its `apiKey` wins over `retrieval.llm.apiKey`, its `baseUrl` over `retrieval.llm.baseUrl`, and its `headers` are sent on every chat request. Needs `retrieval.llm.provider`. Not read for a `vertex` provider. Unset: the key comes from `retrieval.llm.apiKey` as before. See "Credentials from a file" below. |
| `retrieval.llm.apiKey` | `PUBLISHER_RETRIEVAL_LLM_API_KEY` |  | `LLM_API_KEY` | _unset_ | API key for the chat model named by `retrieval.llm` in `publisher.config.json` (OpenAI, an OpenAI-compatible server, Anthropic or Google; not needed for `ollama` or `vertex`). Used for index-time keyphrases and source summaries. Unset with a keyed provider: every LLM feature is off and nothing errors. In `publisher.config.json` only as one `${VAR}` reference; never logged. See "Providers and the retrieval settings" below. |
| `logs.enabled` | `PUBLISHER_LOGS_ENABLED` | `--logs-enabled`, `--no-logs-enabled` |  | `false` | Whether Publisher keeps its own events in the logs store: one row per query (the access record without `#(secure)` given values, the error as a code only), per MCP tool call (with its arguments, which hold what a user searched for; see `PUBLISHER_LOGS_TOOL_ARGUMENTS_ENABLED`), and per materialization build and run. The store is a DuckDB file, `publisher_data/logs/logs.duckdb` under the server root, served by the built-in `logs` environment. Off by default. On, anyone who can reach the server can read every environment's activity through that environment, over REST and over MCP, so turn it on only where every caller may see it, such as a server you run for yourself. Each event is also an OpenTelemetry log record, sent to a collector set with `OTEL_EXPORTER_OTLP_ENDPOINT` whether this is on or off. See [The logs store](local-state.md#the-logs-store). |
| `logs.retentionDays` | `PUBLISHER_LOGS_RETENTION_DAYS` | `--logs-retention-days <n>` |  | `30` | How many days the logs store keeps Publisher's own tables (`server.*`). Older rows are deleted at startup and every six hours after. Tables in any other schema of the store are never touched. |
| `logs.package.enabled` | `PUBLISHER_LOGS_PACKAGE_ENABLED` | `--logs-package-enabled`, `--no-logs-package-enabled` |  | `true` | Whether the built-in `logs` environment serves the bundled `logs` package, whose sources read the logs store. Off, the package is absent from REST and MCP, and events are still written. Turn it off on a server an agent answers questions against, so it cannot read what earlier queries asked. |
| `logs.toolArguments.enabled` | `PUBLISHER_LOGS_TOOL_ARGUMENTS_ENABLED` | `--logs-tool-arguments-enabled`, `--no-logs-tool-arguments-enabled` |  | `true` | Whether a `server.tool_call` row keeps the call's arguments, cut at 16,000 characters. They hold what a user searched for (`get_context` search text and example values) and the Malloy an agent ran. Off, the column is null and the rest of the row is kept. Read only while `PUBLISHER_LOGS_ENABLED` is on: with the store off, a collector's `publisher.tool_call` records never carry arguments. |

<!-- settings-reference:end -->

Publisher also reads these, which it does not own, and the flag that prints the rest:

| Env var                          | CLI flag       | Default                            | Meaning                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| -------------------------------- | -------------- | ---------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `NODE_ENV`                       | —              | _unset_                            | Set to `development` to proxy non-API traffic to the Vite dev server on `:5173`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| `OTEL_EXPORTER_OTLP_ENDPOINT`    | —              | _unset_                            | OpenTelemetry collector endpoint.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| `UV_THREADPOOL_SIZE`             | —              | _unset_ (`16` in the Docker image) | The size of the runtime's native worker pool, on which every blocking DuckDB call runs. The pool is process-wide: every DuckDB instance shares it (storage destinations, package sandboxes, builds, the metadata store), so it caps how many DuckDB statements run at once. Under Bun (the Docker image, a clone) the pool is this when it is an integer of at least 2, else `GOMAXPROCS` on the same terms, else the CPUs the process may use (the cgroup CPU limit, rounded down), with a floor of 2; under Node (`npx`) it is this clamped to 1–1024, else 4. **It must be in the process environment when the server starts**: Bun and libuv read it once, so setting it later (in `process.env`, or a `.env` file the runtime loads after its pool exists) is unreliable. Publisher reads both variables by the runtime's rule; the pool it detected is logged at boot (`Native worker pool: …`). See [deployment.md](deployment.md#the-native-worker-pool).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| `GOOGLE_APPLICATION_CREDENTIALS` | —              | _unset_                            | Fallback path to a GCP service-account JSON for BigQuery connections that don't include inline auth. Ignored when the connection config provides its own credentials.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| `SSL_CERT_FILE`                  | —              | _unset_                            | The CA bundle the `bigquery` extension reads for BigQuery's HTTPS calls. Before each BigQuery attach Publisher points the extension at this file, or, when it is unset or not a readable absolute path, at the first system bundle found (`/etc/ssl/certs/ca-certificates.crt`, `/etc/pki/tls/certs/ca-bundle.crt`, and the other paths the extension knows; none found is logged), and allows that one file under the DuckDB lockdown, where the extension does not look for one itself. Set it on a host whose bundle is elsewhere.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| `ADBC_RESULT_QUEUE_SIZE`         | —              | _unset_                            | <!-- ADBC-SHIM --> **Docker image only; opt-in.** How far the Snowflake ADBC driver may read ahead of the consumer, in Arrow record batches per result stream (`adbc.rpc.result_queue_size`, driver default 100). Applied to every Snowflake statement by the driver shim the image installs (`packages/server/adbc-shim/`), because the `snowflake` extension exposes no way to set it. The driver prefetches result chunks with no bound tied to consumption — a chunk's goroutine frees its concurrency slot as soon as its download finishes, while the decoded records stay queued — so whenever a `snowflake_query()` stream is consumed more slowly than the network delivers it (a `CREATE TABLE AS` into DuckLake on object storage), the remaining result accumulates in memory that `PUBLISHER_DUCKDB_MEMORY_LIMIT` cannot see. Unset, the shim sets nothing and the driver behaves exactly as upstream ships it. `1` makes each stream block after one record until the consumer reaches it. Measured on a 20M-row, 9-column read with a slow single-threaded Parquet writer, cgroup `anon`: 3325 MiB (the whole result resident) at the driver default, 286 MiB flat at `1`, byte-identical output; on a fast 100M-row aggregate `1` cost nothing measurable and removed the 400–1000 MiB the default buffered. Must be a positive integer that fits a C `int`; anything else is logged at driver load as invalid and ignored. Named `ADBC_*` rather than `PUBLISHER_*` on purpose: `PUBLISHER_*` means "read by `config.ts`", and this is read by a C library the server process never touches. (`ADBC_REAL_DRIVER` overrides the path the shim `dlopen`s — a test hook the image never sets; `ADBC_SHIM_DEBUG=1` logs each applied option.) Interim until [iqea-ai/duckdb-snowflake#66](https://github.com/iqea-ai/duckdb-snowflake/issues/66) or [adbc-drivers/snowflake#197](https://github.com/adbc-drivers/snowflake/issues/197) ships; not read by the server process itself, so a non-Docker install has no equivalent. |
| `ADBC_PREFETCH_CONCURRENCY`      | —              | _unset_ (driver default 5)         | <!-- ADBC-SHIM --> **Docker image only.** How many Snowflake result streams the driver downloads in parallel (`adbc.snowflake.rpc.prefetch_concurrency`), applied by the same shim. This is the throughput knob, not the memory one: lowering it to `2` measured 1.3–1.6× slower on a fast 100M-row read while the memory bound above comes entirely from `ADBC_RESULT_QUEUE_SIZE`. Left unset by default; exposed so the two can be tuned independently.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| —                                | `--help`, `-h` | —                                  | Print the full flag list.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |

### Where to put these

Publisher reads them from its environment, and Bun loads a `.env` file from the directory you
start the server in, so a local setup from a clone is one file and no flags (the `npx` bin runs
under Node, which does not load `.env`; export the variables in the shell instead):

```
# .env
PUBLISHER_RETRIEVAL_EMBEDDING_API_KEY=sk-...
PUBLISHER_RETRIEVAL_EMBEDDING_DIMENSIONS=768
```

`.env` is gitignored. [`.env.example`](../.env.example) at the repo root lists the semantic-retrieval
variables with their defaults; copy it to `.env` and fill in the key.

A string anywhere in `publisher.config.json` may also reference an environment variable as
`${VARNAME}`, which is how a warehouse password or an SSH private key stays out of a file that
is usually committed:

```json
"postgresConnection": { "password": "${PGPASSWORD}" }
```

Two things to know before relying on it. The file is read, and every `${VAR}` in it resolved,
on every boot, but only a first boot on a fresh server root or a boot with `--init` acts on it:
a normal boot serves the persisted copy in `publisher.db`, so a connection block added to the
file later is not picked up without `--init`. And that persisted copy holds the _resolved_ value,
in plaintext, in the server root; `--init` wipes it.

A variable that is not set, like any config Publisher cannot parse, is a startup error on every
boot, not just the first. The server prints `PUBLISHER_INIT_FAILED` naming the file, the variable and the remedy, and does
not begin serving:

```
PUBLISHER_INIT_FAILED error="Could not read publisher.config.json: Environment variable
'${TYPOD_NAME}' is not set in configuration file. Fix the file, or move it aside to fall
back to the bundled default."
```

A config file that is simply **absent** is not an error — Publisher falls back to its bundled
default.

`PUBLISHER_QUERY_MAX_RESPONSE_BYTES` measures the shape the caller asked for, not one fixed shape.
On the model-query endpoint that means two requests differing only in `compactJson` reach the
cap at different result sizes. Over MCP it measures the compact rows the tool's envelope is
built from, which is not what the agent receives: the envelope is capped separately at 90k
characters by its own budget.

PostgreSQL and other database-specific connections may also honor their respective driver env vars
(e.g. `PGSSLMODE`).

### The `.mcp.json` the server writes

On startup the server writes a `.mcp.json` into the directory it was run in, naming the MCP endpoint it
actually bound, so an agent started in that directory finds the Malloy tools with no registration
step. This is the one place these rules are written down; the README, `AGENTS.md` and
[deployment.md](deployment.md) point here rather than repeating them.

It lands in the **working** directory, not `--root`, because the file is for whoever opens an
agent there. It only ever creates, and never reads: an existing file may hold other servers and their
credentials, and rewriting it on every boot would churn version-controlled files.

It does not always write one. Whenever it does not, it says so at `info` and prints the `claude mcp add`
command that connects an agent anyway, so the startup log is the authority rather than this list. The one
exception is turning it off with `PUBLISHER_MCP_CONFIG_FILE_ENABLED=false` or `--no-mcp-config-file-enabled`, which is deliberately
silent: you asked for nothing, so it says nothing. Everything below is announced.

| Case                                                         | Why                                                                                                                                                                              |
| ------------------------------------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| The directory already has a `.mcp.json`                      | Only ever created, never edited. Yours is left exactly as it is, unread.                                                                                                         |
| The directory is inside a git working tree                   | An untracked file in a checkout is a surprise in `git status` and gets committed by accident. Your own project is usually a repo, so this is the common case, not an exotic one. |
| The directory is your home directory, or the filesystem root | Nobody opens an agent in either, and a process manager that leaves the working directory unset lands in `/`.                                                                     |
| The MCP port bound is not the one requested                  | `--mcp-port 0` or `PUBLISHER_MCP_PORT=0`, an ephemeral port. That port changes every run, so a saved file would be wrong from the next boot.                                     |
| The write failed                                             | For instance a read-only directory. Nothing is broken: the server is serving, only the convenience file is missing.                                                              |

**With bearer-token authentication on** (`auth.bearerTokens`), no file is written: it lands beside code
that may be committed, so it could not carry the token, and a client it pointed here would only get `401`.
The server says so at `info`, and prints the `claude mcp add … --header` command to run instead. The client sends the header itself, for example:

```bash
claude mcp add --transport http malloy 'http://127.0.0.1:4040/mcp' \
  --header "Authorization: Bearer $PUBLISHER_TOKEN"
```

`X-Publisher-Auth: <token>` is accepted in place of `Authorization: Bearer <token>`, for a client
or gateway whose `Authorization` header already carries another credential:

```bash
claude mcp add --transport http malloy 'http://127.0.0.1:4040/mcp' \
  --header "X-Publisher-Auth: $PUBLISHER_TOKEN"
```

A hand-written `.mcp.json` can name the header with a variable the client expands when it starts, so the
file itself holds no secret:

```json
{
  "mcpServers": {
    "malloy": {
      "type": "http",
      "url": "http://127.0.0.1:4040/mcp",
      "headers": { "Authorization": "Bearer ${PUBLISHER_TOKEN}" }
    }
  }
}
```

The command it prints uses the default local scope, which is the scope that outranks a project
`.mcp.json`. `-s user` would be shadowed by the very file that caused the message.

The URL names the address the server bound, using the loopback literal of that family when the bind is
a wildcard, rather than `localhost`, which is ambiguous across IPv4 and IPv6. That is for correctness,
not isolation: any process running as you can bind the same port.

**The file outlives the server and is never corrected.** A stale one does not simply fail. If something
else holds that port later, perhaps a second Publisher serving different data, an agent started there
connects to it and answers from the wrong model. `list_packages` names the environment and packages
an agent is actually talking to, which is the way to settle it. That detects the accident, which is the
realistic case; it is not proof against a process deliberately holding the port, since that process can
answer too.

The Docker image sets `PUBLISHER_MCP_CONFIG_FILE_ENABLED=false`, since no agent session starts inside a container.

## How get_context searches

Every ranked `get_context` request (a target with `search_text`) is answered by one engine, for every
package. A request with no `search_text` is a listing: it enumerates what its targets name, needs no
index and no model, and works in every state. The engine answers in six steps, each with one job:

1. **Authorize.** The request's scope (model, source, field), with the sources the caller may not see
   taken out: deny-all sources, and those whose `#(authorize)` lock cannot admit
   the caller's givens. The givens also say which stored values the caller may match. A given that
   no source in the scope declares is refused, naming it; a `filter_params` name none declares gets
   a warning.
2. **Build queries.** Every target's text is embedded in one call (when an embedding provider is
   configured).
3. **Search.** For each target, ranked lists over the scope are fused by rank: embedding closeness,
   keyword match (BM25), and matches against the stored values of `#(index)` dimensions (a
   `dimensional_value` target's text, and a `dimension` target's `example_values`). A `source`
   target's hits are sources, each scored by the best embedding row of the source or of any field it
   holds. The best 30 hits per target go on.
4. **Group by source.** The hits are grouped by the source that holds them, and at most seven sources
   are kept: the source of each target's best hit first, then the rest by how high their hits rank
   across the targets (the sum of 1 / rank). A tie goes to the source seen first: by target in the
   request's order, then by its rank in that target's list, then by source key. A `source` target's
   hits count like any target's. A request scoped to one source keeps that one. Each kept source
   offers its own hits and, through its joins (up to three deep), the hits on the other kept sources
   it reaches, under the path a query from it types (`customers.state` on `order_items`), with the
   stored values they matched. When `user_prompt` or a target names a period (a year, a month,
   "monthly", ...), each kept source also offers its own date and time fields.
5. **Rerank.** With an LLM configured, one judge call per kept source that has a field of its own
   for a field target, all at once, is shown that source's doc, the fields search found on it for
   each target (eight targets per call; a source with more gets one call per eight), every target
   and the caller's question (`user_prompt`), and picks the fields of that source that answer each
   target, best first. It is asked for no reason and no score. A `source` target is in no judge
   call. Beside them, one ordering call puts the kept sources in order for the question; it ranks
   the source targets too. The judge chooses and orders; it never adds a field search did not find.
   With no LLM configured, or `fcj.judge: false`, no call is made: each measure target gets its top
   three hits, each dimension target its top five, and any other its top three, and a warning names
   each target that had more, with how many.
6. **Format.** One card per source, in that order, each field naming the targets it answers in
   `matched_targets`. There is no score and no reason: the order of the cards, and of the fields on
   a card, is the ranking. Every source keeps every field its call picked, so which fields a
   response carries does not depend on the order of its cards. A field reached through a join counts
   like the source's own, and carries its `join_path`, a sentence on the rows it follows, and the
   stored values it matched. A `source` target's results are every card its own
   search found, in this order, each naming it in the card's `matched_targets`. A field served
   without the judge's check (its call failed) says so in its `matched_targets` entry. A date field
   picked for a period the question names is marked `also_likely`, at most one per card. No warning
   names a field the response does not carry. Beside `sources` the response carries `clusters` (one
   entry per card: the source to query from and what it answers), `coverage` (target by entry, when
   there is more than one), `unresolved_targets` and `engine: "fcj"`. An answer longer than one page
   carries `next_offset`; call again with the same arguments and that `offset` for the next page of
   the same result (held for 10 minutes).

The engine builds its own index when a package loads (and on reload): a catalog of the package, search
text for each field, a keyword index, a value index of `#(index)` dimensions and the embedding vectors.
It is built in the background, one package at a time across the whole server, because the embedding
provider and its rate limit are shared. A reload does not repeat work: every model call and every
embedding is stored by content, so a package that changed nothing costs none. `#(agent-hidden)` and
`##(agent-hidden)` have no effect: a marked source is indexed and served like any other, and the
mark warns `deprecated-agent-hidden`, with `agent-hidden-deprecated` after it in `codes` (0.30.0 fails the load on it). To keep a source from agents, leave it out of `index.malloy`'s
`export { … }` ([discovery-and-access.md](discovery-and-access.md)), which also makes it
unqueryable by name.

### Embeddings

`PUBLISHER_RETRIEVAL_EMBEDDING_API_KEY` (or `retrieval.embedding` in `publisher.config.json`) turns the closeness list on, so
synonyms and `snake_case` names match by meaning (`departure delay` finds `dep_delay`). Without it,
keyword and value matching still run, so a query only matches entities that share words with it.

What to know before turning it on:

- What leaves the machine: for each field, its name, its doc text (`#(doc)`, else `#"`, else the database's
  description on a connection with `dbmeta` on) and the sentences derived from
  them; every value the value index holds, read from data or from a doc's value list (see [Dimension value search](#dimension-value-search)) (`fcj.valueEmbeddings: false` in a
  package, or `retrieval.dimensionValues.enabled: false`, stops that); and the query strings agents pass to `get_context`. Model source code, other data and query
  results are never sent. Point `PUBLISHER_RETRIEVAL_EMBEDDING_BASE_URL` at a local OpenAI-compatible server (Ollama, vLLM)
  to keep everything on the machine; with a local server also set `PUBLISHER_RETRIEVAL_EMBEDDING_MODEL` to a model that
  server actually serves, since the default names an OpenAI model.
- Storage: vectors are stored in the server's own `publisher.db`, keyed by a content hash, so only new
  or changed text is embedded, across restarts too. `--init` keeps them, and deletes only those of a
  package the config no longer lists. To embed everything again, stop the server and delete
  `publisher.db`.
- When indexing starts: when a package loads, at boot, on add or install, and on reload, without waiting
  for a question. Each batch of up to 256 rows is saved as it returns, so a failure part-way keeps what
  was saved. A 429, a 5xx or a timeout is retried up to five times with exponential backoff and jitter,
  honouring `Retry-After`; a rejected key or another 4xx fails at once. A failed build is tried again by
  the next question after a 60 second cool-down.
- What a search returns while the index is building: a normal result (not an error) with empty
  `sources`, `retrieval: "indexing"`, `retrieval_progress` (`embedded` of `total` vector rows) and a
  warning that says to ask again in a few seconds. A listing
  works now. When the query text cannot be embedded, or the build cannot finish, the response is an
  error whose `retrieval_reason` (`provider-error`, `unavailable`, or `no-credential`; see "Credentials
  from a file") says why. A server with an embedding
  provider never answers with a ranking that differs from the finished index's.
- Checking readiness without watching the log: `GET /api/v0/environments/{env}/packages/{pkg}/embedding-index`
  returns the index's state (an older server carries the same object as `embeddingIndex` on
  `GET …/packages/{pkg}` while its `PUBLISHER_PACKAGE_INLINE_FIELDS` is `on`, a setting 0.27.0 removed). Its `status` is `lexical` (no embedding provider is configured: a mode, not a
  failure), `indexing`, `ready` or `error`, and its `fcj` object holds the engine's own state, including
  the build report once built and `lastError.message` after a failed build. The row and entity counts
  are `0`: the engine keeps no per-entity index to count. Poll until `ready` before measuring retrieval
  quality. After a restart every package reads `indexing` until its turn in the queue has checked its
  stored vectors, which is quick when nothing changed.
- What was removed with the earlier search: `retrieval.indexing.maxEntities` was removed (the server
  logs a warning if it is still set, and starts), `PUBLISHER_RETRIEVAL_EMBEDDING_MIN_SIMILARITY` now applies to `search_database_schema`
  only, and a response no longer carries `below_cutoff_count` or `total_entities`. The engine has no
  similarity floor: it returns the best candidates and lets the judge decide, and a target nothing
  answers is named in `unresolved_targets`.
- To measure the engine on your own models, use the `eval-loop` skill.

### Providers and the retrieval settings

Retrieval settings have two owners. The **server operator** owns the `retrieval` block below; a
**package author** owns the package's `publisher.json`. Every key of the operator's block also has a
variable and a flag derived from it, like every other setting: `retrieval.llm.provider` is
`PUBLISHER_RETRIEVAL_LLM_PROVIDER` and `--retrieval-llm-provider` (the reference table above lists
each). The block is put together from every source first, by the one precedence (flag, variable, file),
and then checked as one object, because `provider` decides which other keys apply. So a variable that
switches the provider is checked against the file's other keys, and a refusal ends with where each key
it concerns came from: `Given: retrieval.llm.provider from PUBLISHER_RETRIEVAL_LLM_PROVIDER;
retrieval.llm.model from /publisher/publisher.config.json.` A package can switch a feature on but never past what the operator allows: the
credentials, what may leave the machine and the spend ceilings are all in the operator's file.

`publisher.config.json`, the `retrieval` block (every key is optional):

```json
{
  "retrieval": {
    "llm": {
      "provider": "anthropic",
      "model": "<a model your provider serves>",
      "timeoutMs": 30000,
      "concurrency": 4,
      "maxCallsPerSync": 300,
      "maxCallsPerRequest": 20
    },
    "embedding": {
      "provider": "openai",
      "model": "text-embedding-3-small",
      "dimensions": 512,
      "queryPrefix": "",
      "documentPrefix": "",
      "timeoutMs": 30000
    }
  }
}
```

| Key                                                                 | Meaning                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| ------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `llm.provider`                                                      | One of `openai`, `openai-compatible`, `ollama`, `anthropic`, `google`, `vertex`. Setting it is what turns LLM features on (see below). Required with `llm.model`.                                                                                                                                                                                                                                                                                   |
| `llm.model`                                                         | The chat model name your provider serves. Required.                                                                                                                                                                                                                                                                                                                                                                                                 |
| `llm.baseUrl`                                                       | Required for `openai-compatible`. Defaults: `openai` `https://api.openai.com/v1`, `ollama` `http://localhost:11434/v1`, `anthropic` `https://api.anthropic.com`, `google` `https://generativelanguage.googleapis.com`.                                                                                                                                                                                                                              |
| `llm.projectId`, `llm.location`                                     | Required for `vertex` (for example `us-central1`, or `global`).                                                                                                                                                                                                                                                                                                                                                                                     |
| `llm.timeoutMs` / `concurrency`                                     | Per-attempt timeout (default `30000`) and how many calls run at once (default `4`). A `get_context` judge attempt gets a fifth of it, at least 6 s (see "The judge").                                                                                                                                                                                                                                                                               |
| `llm.maxCallsPerSync`                                               | Spend ceiling. At most this many chat requests in one index build, across source summaries and the index-time question and doc-part steps (default `300`). A retry and the re-ask that repairs a JSON reply each count. A package cannot raise it.                                                                                                                                                                                                  |
| `llm.maxCallsPerRequest`                                            | Spend ceiling. At most this many chat calls in one `get_context` request (default `20`; a positive integer). A package cannot raise it. A pick call it refuses is a failed call (see "The judge").                                                                                                                                                                                                                                                  |
| `embedding.provider`                                                | One of `openai`, `openai-compatible`, `ollama`, `google`, `vertex` (Anthropic has no embeddings API). Omitted: the `EMBEDDING_*` variables decide, as before.                                                                                                                                                                                                                                                                                       |
| `embedding.model`, `dimensions`, `baseUrl`, `projectId`, `location` | As for `llm`. `model` defaults to `text-embedding-3-small` for `openai` and is required for the other providers. `dimensions` is omitted from requests when unset.                                                                                                                                                                                                                                                                                  |
| `embedding.queryPrefix` / `documentPrefix`                          | Text put before a search query / before indexed text (default empty). `nomic-embed-text` wants `search_query: ` and `search_document: `. Changing `documentPrefix` re-embeds; changing `queryPrefix` does not.                                                                                                                                                                                                                                      |
| `embedding.timeoutMs`                                               | Per-attempt timeout of one bulk embedding request, for the package and connection-schema indexes (default `30000`). Raise it for a slow embedding server, such as a local model on CPU; a higher value also lets the first `search_database_schema` call for a schema wait longer before it ranks lexically. A search query's embedding keeps its 5 s limit. Also `PUBLISHER_RETRIEVAL_EMBEDDING_TIMEOUT_MS` or `--retrieval-embedding-timeout-ms`. |
| `dimensionValues.enabled`                                           | See "Dimension value search".                                                                                                                                                                                                                                                                                                                                                                                                                       |
| `dimensionValues.givens`                                            | Local development only: givens passed to value-index reads. See "Narrowing the value index for local development".                                                                                                                                                                                                                                                                                                                                  |

**Keys.** Secrets are environment variables only, never file entries: `PUBLISHER_RETRIEVAL_LLM_API_KEY` for the chat
model and `PUBLISHER_RETRIEVAL_EMBEDDING_API_KEY` for the embedding model (they are separate because the two are often
from different vendors with separate budgets). `ollama` needs no key. `vertex` needs none either: it
signs requests with Application Default Credentials (`gcloud auth application-default login`, or
the service account the process runs as) and the `cloud-platform` scope. A key is never logged, and
an ambient `OPENAI_API_KEY` is never read.

**Precedence.** When a key is set in the file and the matching `EMBEDDING_*` variable
(`PUBLISHER_RETRIEVAL_EMBEDDING_MODEL`, `PUBLISHER_RETRIEVAL_EMBEDDING_BASE_URL`, `PUBLISHER_RETRIEVAL_EMBEDDING_DIMENSIONS`) is also set, the file wins; the
variable fills in anything the file leaves out.

**When the LLM is on.** LLM features are on if and only if `retrieval.llm.provider` is set and
either `PUBLISHER_RETRIEVAL_LLM_API_KEY` is set or the provider is `ollama` or `vertex`. Otherwise they are all off and
nothing errors: the server logs a warning if a provider is named without a key, and `get_context`
answers without the judge, the index-time questions and the source summaries.

**Validation.** A bad value stops the server at startup with a message that names the key, what
was expected and a fix, for example `Invalid retrieval.llm.provider: expected one of openai,
openai-compatible, ollama, anthropic, google, vertex, got "cohere". Fix: ...`. Inside `llm`,
`embedding` and `dimensionValues`, and at the top of the `retrieval` block, an unknown key is an
error that lists the valid ones, so a typo stops the server instead of being ignored. The exceptions are
`indexing` and `egress`, whose only settings (`indexing.maxEntities`, `egress.preset`) were removed: either
block loads and is not read, and a block that holds anything (a value that is not `null` or blank) logs
one warning at startup.

**Providers.** Each provider is called directly over HTTPS, with no vendor SDK. Failed calls retry
the same way for every provider: a 429, 408, 5xx or timeout is retried up to five times with
jittered exponential backoff and `Retry-After` honoured; a 401, 403 or other 4xx fails at once.
After three failed calls in a row a provider is refused for a minute so a dead endpoint costs a few
timeouts, not one per entity. A reply body that drops or times out after good headers counts as a
network failure and is retried; only a body that arrives whole and is not JSON fails at once. OpenAI's
`gpt-5` and `o`-series models are sent no `temperature`, because the API rejects it; every other
model is sent `0`. Vertex AI errors show the caller the status and a fixed sentence, since its
messages name the project, and a credentials failure shows the fix without the key file path; the
full text stays in the log. JSON replies are read out of code fences, checked, and re-asked once
with the validation error if wrong. Calls, failures, retries, tokens and latency are exported as
`publisher_llm_*` metrics.

| Provider                      | Chat                                                                     | Embeddings                                                          | Auth                                                         |
| ----------------------------- | ------------------------------------------------------------------------ | ------------------------------------------------------------------- | ------------------------------------------------------------ |
| `openai`, `openai-compatible` | `POST <baseUrl>/chat/completions`                                        | `POST <baseUrl>/embeddings`, up to 512 texts per request            | `Authorization: Bearer`                                      |
| `ollama`                      | same, against the local compatibility API                                | same                                                                | none                                                         |
| `anthropic`                   | `POST /v1/messages`, `anthropic-version: 2023-06-01`                     | none                                                                | `x-api-key`                                                  |
| `google`                      | `models/<model>:generateContent`                                         | `models/<model>:batchEmbedContents`, up to 100 per request\*        | `x-goog-api-key`                                             |
| `vertex`                      | the same model path under `projects/<p>/locations/<l>/publishers/google` | `:predict`, 250 instances per request, 1 for `gemini-embedding-*`\* | `Authorization: Bearer` from Application Default Credentials |

\* Batch limits are constants in the adapters, to be verified against the vendor's current
documentation; a vendor that lowers its limit fails the request with a 400 that names it.

### Credentials from a file

A key in a variable is read once, at startup. When the key arrives after the server starts, or
changes while it runs (a mounted secret that rotates, say), name a JSON file instead:
`retrieval.embedding.credentialFile` (`PUBLISHER_RETRIEVAL_EMBEDDING_CREDENTIAL_FILE`) for the
embedding model and `retrieval.llm.credentialFile` (`PUBLISHER_RETRIEVAL_LLM_CREDENTIAL_FILE`) for the
chat model. Both may name the same file. Unset, nothing changes.

The file is one JSON object:

```json
{
  "baseUrl": "https://gateway.example.com/v1",
  "apiKey": "sk-...",
  "headers": { "x-example-header": "example-value" }
}
```

- `apiKey` (a string, or `null`): wins over `PUBLISHER_RETRIEVAL_EMBEDDING_API_KEY` or
  `PUBLISHER_RETRIEVAL_LLM_API_KEY`. Left out, the variable's key is used. `null` (or `""`) with a
  `reason` means there is no key for now. `null` with no `reason` counts as no key at all.
- `reason` (a string): why `apiKey` is `null`, in your own words. `get_context` quotes it in a
  warning; its `retrieval_reason` is always `credential-withheld`.
- `baseUrl` (optional): wins over `retrieval.<kind>.baseUrl`.
- `headers` (optional, names to strings): sent on every embedding request (the embedding file) or
  chat request (the LLM file). A value must be printable ASCII on one line. A header the client
  already sends, `Authorization` among them, is never replaced. A value of 8 characters or more is masked in errors; a shorter one is not treated
  as a secret.
- Any other field is ignored.

Write the file atomically: write a temporary file, then rename it over this one. Give it mode `0600`.

At each embedding or chat call, Publisher checks the file's modification time, size and inode, and
reads the file again only when one of them changed. So a new key reaches the next call with no restart.
Stored vectors are keyed by their text and the model name, not the key, so a new key never embeds
anything again. A file that is missing, cannot be read, or is not a JSON object of this shape counts as
no key; the log says so once per change, naming the file and never quoting it (a bad header is named
by its position). The key is masked in errors, as a key from a variable is.

A key the provider refuses (401 or 403) is a provider error, not a missing key: the build fails, or
the search answers `error`, as with a bad key in a variable. To take a key away, write
`"apiKey": null` with a `reason` to the file before the key stops working, not after. A `null`
with no `reason` counts as no key at all, so every search answers `error`.

A package whose index was built while the embedding file held no key has no vectors. Once the file
holds a key, the package's next `get_context` search, or the next read of its
`GET …/packages/{pkg}/embedding-index`, starts the build again. Each package is built again at its
own next search or read, not all at once. The same happens for a package built while the LLM file
held no key, at the start of the build or at any index-time LLM call during it, whose index then
lacks some questions, doc parts or summaries; the check reads the LLM file even when the package's
judge is off. A key that arrives while a build is running is used too: that build lands without
it, and the next search starts the build again. A key that leaves the file while a build runs,
including while it embeds stored values, is recorded the same way, with no cool-down, so its
return starts the build again. A status read starts a rebuild only for a key that arrived, and
only for the package version being served, never for an older one read by `versionId`. An index
that has vectors is not rebuilt while the embedding file holds no key, for any reason: it waits
for the key, so its vectors answer as soon as the key is back. A rebuild that runs while the LLM
file holds no key reuses the questions and doc parts already stored, and asks the LLM for nothing. Either way the package keeps answering from the
index it has while the new one builds. If that build fails, the old index keeps answering and the
build is tried again after a cool-down: a minute, doubling with each failure in a row, up to an
hour.

What `get_context` answers with an embedding credential file configured:

| The file                                                        | `retrieval`                                                | `retrieval_reason`       |
| --------------------------------------------------------------- | ---------------------------------------------------------- | ------------------------ |
| holds a key                                                     | `semantic`, or `indexing` with `retrieval_progress`        | none                     |
| gained a key, and the vectors are building                      | `lexical`, with `retrieval_progress` once embedding starts | `vectors-rebuilding`     |
| gained a key, and building the vectors failed                   | `lexical`, until the build is tried again                  | `vectors-rebuild-failed` |
| says `"apiKey": null` with a `reason`                           | `lexical`, with the file's `reason` in `warnings`          | `credential-withheld`    |
| is missing, unreadable, or holds no key and no reason           | `error`                                                    | `no-credential`          |
| holds a key, and the provider call fails (401 and 403 included) | `error`                                                    | `provider-error`         |

`retrieval_reason` is always one of seven server codes: the five above, plus two errors that do not
depend on the file, `unavailable` (the package's search index could not be built; it is tried again
after a cool-down) and `invalid-givens` (a given the call supplied failed validation; the error names
it). `GET …/packages/{pkg}/embedding-index`
agrees: `lexical` with `reason: "credential-withheld"` while the file withholds the key, `error` while it is missing, `indexing`, with
the counts rising, while the vectors are built, and `lexical` with `reason: "cooldown"` while a
failed build waits to be tried again (`lastError.retryAt` says when).

With the LLM file holding no key, `get_context` answers without the judge, as with no LLM. The same
holds when the key leaves the file during the search: the answer is unjudged, with a warning that
says so. A key the LLM provider refuses is a judge failure, as any judge error is: the answer keeps
search's order, with `ranking: "search"` and a warning.

Every ranked answer also carries `retrieval_model`, the embedding model and its width
(`text-embedding-3-small@512`), and `judge_model`: the judge's `provider/model` when a judge is on
for the search, `off` when none is (the package turned it off, no LLM, or the LLM file holds no key),
or `failed` when every ranking call failed. An answer with no ranking (still indexing, an error, out
of time) says `off`. It is decided when the search runs, so every page of one search says the
same.

### Package settings (`retrieval` in publisher.json)

How one package is searched and indexed. It is read when the package loads, so a change takes effect
on reload (and a reload that changes nothing keeps the warm index):

```json
{
  "name": "storefront",
  "retrieval": {
    "fcj": { "valueCap": 2000 },
    "sourceSummary": { "enabled": "auto" },
    "prompts": { "judge": "prompts/judge.md" }
  }
}
```

| Key                                                                               | Values                    | Default  | Meaning                                                                                                                                                                         |
| --------------------------------------------------------------------------------- | ------------------------- | -------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `fcj`                                                                             | an object                 | defaults | The engine's own settings, below. Every key is optional.                                                                                                                        |
| `sourceSummary.enabled`                                                           | `auto`, `true`, `false`   | `auto`   | See "Source summaries". `auto`: on when the operator has an LLM configured. `true` with no LLM configured is an error at package load.                                          |
| `prompts.judge`, `prompts.docParts`, `prompts.questions`, `prompts.sourceSummary` | a path inside the package | built in | A file holding the instructions the LLM gets for that step. Absolute paths and anything that resolves outside the package directory (including through a symlink) are rejected. |

An unknown key is an error that names the valid keys, and the package is not served until it is
fixed (HTTP 424, like any unusable publisher.json).

**Deprecated: keys that no longer do anything.** `representation`, `keyphrases`, `refine`, `rerank`,
`sourceMatch`, and the prompts `prompts.keyphrase`, `prompts.refine`, `prompts.rerank` and
`prompts.sourceMatch` belong to the search that this engine replaced. A package that still sets one
loads, whatever the value; the key is ignored (a prompt file it names is not read), and the package's
`warnings` carry one entry for each, naming the key and saying it no longer does anything. Remove them:
they are deprecated, and a later release refuses them like any other unknown `retrieval` key
([#1540](https://github.com/malloydata/publisher/issues/1540)).
`engine` is not one of them: no release read it, so it is an unknown key and fails the load.
The judge replaces `refine`, `rerank` and `sourceMatch`: turn it off with `fcj.judge: false`, or give
it other instructions with `prompts.judge`.

The `fcj` keys, with their defaults:

| Key                   | Default | Meaning                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| --------------------- | ------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `fcj.judge`           | `auto`  | The judge's calls (step 5). `auto`: on when an LLM is configured. `false` returns each target's best few hits instead, and sends nothing to the LLM at request time.                                                                                                                                                                                                                                                                                                                                 |
| `fcj.values`          | `true`  | Use the value index of `#(index)` dimensions and the value lists docs give.                                                                                                                                                                                                                                                                                                                                                                                                                          |
| `fcj.valueCap`        | `5000`  | Most values indexed per dimension, the most frequent kept.                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| `fcj.valueEmbeddings` | `true`  | Also embed the stored values at index time, so a phrase finds a dimension by the meaning of its values (`sneakers` finds the dimension that stores `Athletic Shoes`). `false` sends no stored value to the embedding provider. Each stored value is embedded, those read through a gate and those from a doc's value list included, unless the build stops first (a package removed mid-build), in which case a later build embeds the rest (see [Dimension value search](#dimension-value-search)). |
| `fcj.questions`       | `auto`  | Index-time questions written by the LLM for each field, embedded as extra rows. As for `sourceSummary.enabled`.                                                                                                                                                                                                                                                                                                                                                                                      |
| `fcj.docParts`        | `auto`  | Index-time split of long docs by the LLM; by rules otherwise. As for `fcj.questions`. By rules, a sentence with a word like `only`, `must` or `exclude` is a rule and is not searched, except a doc's first sentence, which is always searched.                                                                                                                                                                                                                                                      |

**Retired `fcj` keys.** `perTarget`, `keyword`, `connect`, `listTopK`, `listUnion`, `listRoutes`,
`dropRoutesAt`, `maxClusters`, `clusterTopK`, `hopDiscount`, `coverFraction`, `measureWeight`,
`reachDepth`, `contenderShare`, `collapseCopies`, `joinedCopies`, `unservedCopies`, `alsoLikely`,
`alsoLikelyTwins`, `twinRule`, `readingsRule`, `splitBundles`, `splitItemPicks`, `dateRange`,
`questionsPrompt`, `questionsPerNode` and `judgeLlm` tuned the search modes this engine replaced. A
package that still sets one loads, whatever the value; the key is ignored, and the package's
`warnings` carry one entry for each, naming the key. Remove them.

### The judge

The judge is step 5: one chat call per kept source (at most seven), up to `retrieval.llm.concurrency`
at a time, plus one ordering call when two or more sources are kept. A pick call sees one source's doc,
every target verbatim, the caller's `user_prompt`, and for each target the fields search found on that
source with their kind, type and full doc text, rules included. It never sees an access predicate or a
field's code. The ordering call sees each kept source's doc (quoted, the docs together cut to about
12,000 characters), the names of the fields search found on it, every target and `user_prompt`. A
target no source's call picks anything for comes back in `unresolved_targets`, which is the agent's
signal to ask or to search again.

For a `dimensional_value` target, each candidate field says how its stored values matched (exact, words,
typo or meaning), their scores, and the values themselves, each with a label, and the judge names the
ones it means. A listed value it does not name is left out of the
answer; a value that holds a named one as whole words, and a value past the five it was shown, stay. It
picks nothing when no listed value is the target's value or a form of it (a typo, a different case, an
abbreviation, a synonym).

**Time bounds.** A pick call gets two attempts, each at most a fifth of `retrieval.llm.timeoutMs`
(never less than 6 seconds, never more than `timeoutMs` itself: 6 seconds at the default `30000`), and
the whole step gets two attempts' worth (12 seconds at the default, at most 60). A slow self-hosted
model is given more by raising `timeoutMs`: at `120000` an attempt may take 24 seconds. The ordering
call gets one attempt, with one pick attempt's time once it is sent. A call that runs out of this time
does not count toward the chat model's outage cooldown, so a slow model does not stop other requests'
LLM steps. A source with more than eight targets is
asked in several pick calls, eight targets each.

**A search has 90 seconds.** One that runs out of time answers every target in `unresolved_targets`, with a
warning that names a narrower scope to retry with (`scopes[].source`, and for a value
`scopes[].entity_name`). It does not fall back to a cheaper search.

`retrieval.llm.maxCallsPerRequest` (default 20) bounds the chat requests one `get_context` call sends.
It counts HTTP requests to the vendor, and the re-ask that repairs a JSON reply counts as one. The check
runs before each request, so the one that would pass the limit is not sent. A pick or ordering request
is not retried on its own: a 429 or a timeout fails that attempt, and a failed pick call is asked again
only in the second round below. The index build keeps the full retry ladder.

The limit is spent before a pick call is sent, not as it goes: a pick call is sent only while two requests
are left for it, its own and room for the re-ask that repairs its JSON. When the
request has more than one source to order, one request is kept for the ordering call first. So a limit
of `n` sends at most `floor((n - 1) / 2)` pick calls in the first round when there is an ordering call,
and `floor(n / 2)` when there is not: with a limit of 3, one pick call and the ordering call are sent,
and every other source is served its top search matches, unchecked. A failed pick call is tried again
only while two requests are left for each retry. The default of 20 sends a first pick call for each of the seven sources a
search keeps, when none has more than eight targets.

**A failed judge never fails the call.** A pick call that fails twice, is still running at the step's
deadline, or is never sent because `maxCallsPerRequest` leaves no room for it, does not drop its source:
each target it was asked about is served that source's own top two search hits, unjudged, with a
`matched_targets` entry that says the final ranking step did not check it, and a warning names the
source. If every pick call fails, the response is each target's top few
search hits, with a warning that starts "The final ranking step was unavailable, so these results are
the top few search matches without it." The ordering call gets one pick attempt's time once sent; a
late or unusable ordering reply keeps the order of step 4. Either way the response's `ranking` is
`"search"`.
`fcj.judge: false` answers without the judge. A listing runs no LLM step.

**Trace.** A request that carries the header `X-Publisher-Retrieval-Trace: summary` gets a
`retrieval_trace` block with one row per step (`authorize`, `queries`, `search`, `group`, `rerank`,
`format`); `full` adds what each step kept and why: the hits, the kept sources, each judge call's
outcome and picks, and how the order was reached. Its `indexed` list gives, for each field or source
search offered, the text it was searched by (`text`, which is embedded and keyword-indexed, and any
generated `questions`), the sentences of its doc filed as rules (`doc_rules`), which are shown to
the judge and not searched (when the split is by rules, a first sentence listed there is searched
as well), and who split the doc (`doc_split_by`: `model` or `rules`). The same durations are exported as the
`publisher_get_context_box_duration_ms` histogram, labelled `box`. Starting the server with `PUBLISHER_MCP_TRACE=retrieval` writes the same summary to
the server log, one "Retrieval trace" line per ranked call, and adds nothing to a response. The trace
holds counts and timings, and the header is a diagnostic only: it changes no result.

```json
{
  "retrieval_trace": {
    "engine": "fcj",
    "stages": [
      {
        "name": "rerank",
        "status": "ran",
        "ms": 1412,
        "in": 3,
        "out": 3,
        "llm_calls": 4,
        "tokens": { "input": 9210, "output": 390 }
      }
    ]
  }
}
```

`status` is `ran`, `skipped` (no LLM, or `fcj.judge: false`) or `failed` (for `rerank`: every pick call
failed, and the top search hits were served).

### Source summaries

A source summary is a paragraph about one source plus a one-line label, written by the LLM at index
time, once, and stored in the `source_summaries` table of `publisher.db`. It is a step of the index
build, so it runs only when the server has an LLM. With `sourceSummary.enabled: "auto"` (the default)
it is on whenever an LLM is configured; `true` with no LLM configured stops the package from loading;
`false` turns it off.

For each source the model gets one call. It is shown the source name, the source's doc text (or
`No source docs.`), and the source's fields in four groups, Dimensions, Measures, Views and Joins,
each line `name (type): doc text on one line`. Each joined source is nested under the source with its
own fields, up to three joins deep and 20 joined sources. A source or joined source with more than
200 fields shows 200 of them, spread over the groups, and says `Showing 200 of N fields`. Nothing
else is sent: no code, and no access predicate (every annotation line other than the doc is removed).
A source with no fields of its own is skipped, as is a source the package hides or locks (it is not an
entity).

The reply is `{"summary": "...", "one_line_summary": "..."}`. The summary is prose that names fields in
backticks; the one-liner is one sentence of at most 120 characters. A source with no doc text
must get exactly ``The `<name>` source.``, so the model cannot invent a purpose. A reply that breaks
a rule is shown back to the model once with the reason; if it is still wrong, the step fails.

A source is identified by its model file and its name, so two files that each define `orders` get
their own summary, and a join expands the source in the file it names. One field's doc text is cut to
500 characters in the prompt, and a prompt over 60,000 characters shows fewer joined sources, then fewer
fields, with a line that says what was left out. For a local model (`llm.provider` `ollama`) the cap
is 6,000 characters: Ollama's default context window (2,048 to 4,096 tokens) cuts a longer prompt
silently, so the summary would be written from a partial field list with no error. If you serve a model
with a larger window you cannot raise this cap; use a hosted model for large packages.

A stored summary is reused until anything the model is shown changes (the source's doc, any field's
name, type or doc, a join, the joined sources' fields), the prompt text or the model, so a restart,
reload or republish of an unchanged package makes no summary call. A change rewrites exactly the
sources it touches: editing a field of `customers` rewrites `customers` and every source that nests it.
`prompts.sourceSummary` replaces the instructions (a file inside the package); the source, its docs,
the field list and the reply format are added by the server.

The step makes one call per source, up to `retrieval.llm.concurrency` at a time, saves each summary as
it returns, and counts against `retrieval.llm.maxCallsPerSync` (sources left over wait for the next
build, which starts on a server restart or after the package's content changes). If a call fails
after its retries and re-ask, the summaries are skipped for that build with a warning in the server log,
keeping the ones already saved; a stored summary that is out of date and could not be rewritten is
deleted, never served.

When a summary is stored for a source, its card's `source_info.one_line_summary` is the model's
one-liner in place of the first line of the source's doc, and the engine searches it as part of the
source's text. A source with no stored summary, and any package or server with summaries off, answers
with the first line of its doc. Listings (a `source` target with no text) are unchanged.

### Dimension value search

A `get_context` target `{"target_type": "dimensional_value", "search_text": "Home Gardeners"}` returns the
string the data stores for what the user typed (`Home Gardeners (In-Season)`) and the dimension that
holds it, as `values[]` on that dimension's entity: `{value, relevance, search_text}`, best first, at most
10 per dimension. Only a `dimensional_value` target searches values. A `dimension` target's text is never
searched as a value: send each value the user named as its own `dimensional_value` target, beside the
`dimension` target for its field. Once you know the field, scope the value search to it with `scopes[].source`
and `entity_name`; an unscoped value search is allowed, but slower, and can return look-alike values from
other fields.

A value target also searches field descriptions by keyword, so a field whose values are not indexed can
still be offered for it. Its card then carries no `values`, and a warning says its values were not checked.

**Which values are searched.** The index build reads the distinct values of `#(index)` dimensions, on
the sources **Access** below allows, through the same call `execute_query` uses. It also takes the value
lists a doc gives ("one of DTC, B2B, Amazon"). It matches a phrase against them: the same string, the
same after case, accents, punctuation and spacing, a partial phrase, and a typo (one edit in a word of 4
or 5 letters, two in a longer one). With an embedding provider they are also matched by meaning, and
are sent to that provider. Tagging a dimension `#(index)` is what allows the values read from its data
to be sent. A doc's value list is part of the doc, so it is sent whether or not its dimension is tagged.
`fcj.valueEmbeddings: false` keeps every value on the server. A dimension no one tagged `#(index)` has no
values read from data.

An `#(index)` dimension of a joined source is also read through a served source that joins it, when
the package does not serve the joined source itself: `run: obs -> { group_by: species.species_name }`.
That read is `obs`'s, so the **Access** rules below apply to `obs`, and `species`'s own gate is not
consulted, as for a query: a gate on a joined source does not fire through a join the model declares
([authorize.md](authorize.md#the-entry-point-and-only-the-entry-point)). So no gate on `species`, a
lock or a row filter of any kind, keeps its values out of the index, or away from the embedding
provider, once an ungated `obs` joins it. The one exception is a source whose gate denies every caller
(`#(authorize) false`): a field reached through it is never read, whether or not its file exports it.
A source that extends a deny-all source and declares its own `#(authorize)` is judged by its own gate;
one that declares none inherits the deny-all. The join walk goes up to 8 joins deep. Every served source that reaches
the field within two joins gets a copy of it; past that, a field gets copies on at most three served
sources in all, nearest first. To keep values read from data off the provider, leave the dimension
untagged, or set `fcj.valueEmbeddings: false`.

Reads run one at a time, at most 60 seconds each and 5 minutes for the whole build. A read the server
refuses because it is at `PUBLISHER_QUERY_MAX_CONCURRENT`, one that times out, and one the 5 minutes did
not reach leave that dimension's values out of the build. The index still serves, the server log names the
dimension, and the first question after a cool-down builds the index again in the background, reading only
those dimensions, while the old one keeps answering. The cool-down is one minute and doubles each time a
build leaves values unread, up to an hour. Any other failed read (a query error, a missing table) is skipped until the package
reloads, since reading again would fail the same way. A dimension that holds no values is not a failure.

**Reads are stored and reused.** Each read is stored in the server's database, once per dimension and per
combination of listed givens. A later build reuses it instead of reading again, whether after a model
edit, a reload or a restart. A stored read is reused while it is not yet due (below) and its source's
compiled definition is unchanged, apart from docs and line positions. So editing a doc reads nothing.
Changing anything else in a source (its table, a `where:`, a join, any field, a gate) reads that source's
`#(index)` dimensions again, and other sources keep theirs. Listing one more given value reads only
that value. A source is read once for each combination of the listed givens it names, so a source that
names none is read once. A read is also redone when a connection is pointed at another database,
account or role; a rotated password or token does not count. `--init` keeps stored reads, apart from
those of a package the config no longer lists.

**A run's new data is read again.** A dimension that reads a stored table or an extract (the tables the
build plan's `indexes` lists for it) keeps its read only while the same build of each is bound. When a
run binds new data for one (a new extract generation, a rebuilt table), the index is built again in the
background once the bind commits, with no reload, reading only the dimensions whose bound tables
changed, while the old index keeps answering. A dimension the plan lists as `null` or does not list, or
any dimension while the served plan cannot be read (during an extract-plan refresh), is keyed on every
bound table: it is read again after any such bind, and once after upgrading if the package has bound
tables.

**A live source's values are read again on a clock.** A dimension that reads no stored table is read
again when its read comes due: after its `#(index)` note's `freshness.window=`, else after the package
default window (`materialization.freshness.window` in `publisher.json`), else once the package
`materialization.schedule` has fired since the read, else after 24 hours. The 24-hour default is the
value index's alone; a stored table with no window and no schedule is built once and never refreshed
on a clock. The first request that reaches the index after a read is due is answered from the index it has, and the
index is built again behind it, reading only the dimensions that are due. An index nobody uses is not
read again until it is. A dimension that reads a stored table is read again when that table is rebuilt
(above), and otherwise reuses its read for 24 hours. See [freshness](freshness.md).

**Access.** A value is data, and a gate applies to it as it does to `execute_query`.

- **A source whose only gate splits rows by a given** is indexed for the values of that given you list
  in `retrieval.dimensionValues.givens` (below), and skipped otherwise, with a server log line that names
  the setting. That means every `#(access_filter)` term is `column = $GIVEN` over a scalar given, no
  given in the source's model is secure, and no source it joins has an `#(authorize)` or a secure given.
  An example is `#(access_filter) report_id = $REPORT_ID`. Each listed value is read through the gate,
  like any query that passes it, and each stored value is tagged with the given value it was read
  with. A search returns a stored value only to a caller whose `givens` name that same given value, as
  hosted Credible does. A number given is compared as a number (`7` and `"7.0"` match); any other given's is compared as text (`"001"` and
  `"1"` do not). Nothing reads every given value at once: on a production model that is a scan of the whole
  table, and the cap would keep values for almost none of them.
- **A source with an `#(authorize)` lock**, under the same rules, is read with the givens you list, and
  its values are stored. A lock decides only whether a caller may query the source, never which rows,
  so at search time the lock is checked against the caller's `givens` with the same check a query runs.
  A caller it refuses gets none of the source's stored values. If the listed givens do not pass the
  lock, the read is refused and the source is skipped.
- **Any other gated source** is never read at index time and its values are never embedded. For a
  joined field, the source that counts is the one it is read through (above). When a
  `dimensional_value` target reaches one of its dimensions, because the target is scoped to it or because
  the search picked it by its name or doc, the values are read when asked, through the query path, with
  the caller's givens. The same read answers for a source gated by `column = $GIVEN` when the caller's
  given value is not listed.
  - `#(authorize)`: a caller whose givens do not pass gets no values from that source. The source still
    returns, with its dimensions and no `values`, and a warning says the values were withheld.
  - `#(access_filter)`: values come only from rows the filter admits. With no givens the gate cannot
    apply and the source is withheld.

  That read takes up to 2,000 values in no set order, so a rare value can be missed, and a dimension the
  search did not pick is not read. For a source gated by `column = $GIVEN`, listing its values in
  `retrieval.dimensionValues.givens` is the reliable path.

- `get_context` takes an optional `givens` argument, with the trust `execute_query`'s `givens` has: the
  caller asserts them. It is read by this lookup, and it picks which given value's stored values a search
  returns. See [authorize.md](authorize.md#security-model).

A value search that pins no dimension says which gated sources it skipped.

**Settings.** Both live in `publisher.config.json`, the local server's own file, which publishing a
package never carries.

- `retrieval.dimensionValues.enabled` (default `true`): `false` reads no `#(index)` value when a
  package's index is built, whatever the package's `fcj.values` says. A `dimensional_value` target then
  answers with the "No index for target_type" warning.
- `retrieval.dimensionValues.givens`: for local development only. The givens the index reads with,
  per package. See the next section.

#### Narrowing the value index for local development

`retrieval.dimensionValues.givens` is a local development tool. It decides what a local server's
value index reads. Hosted Credible never reads it, and publishing a package never carries it, because
it lives in the server's own `publisher.config.json`.

**The rule.** The givens you list are passed to every value read. A source whose model filters on one
of them is read with the value you listed, so its stored values come only from the matching rows. A
source that never uses the given is read whole.

Use it when:

- **A source needs a given to be read at all**, because it is gated by one or filters on one with no
  default. With nothing listed, its `#(index)` dimensions are skipped and value search finds nothing
  there.
- **A source is too large to read whole on every local build**, and a slice is enough to work against.

**An example, with the bundled `storefront` package.** Its `data_app.malloy` declares
`scoped_orders`, which filters `region ~ $REGION`. `REGION` defaults to every region. List one region:

```json
{
  "environments": [ ... ],
  "retrieval": { "dimensionValues": { "givens": {
    "storefront": { "REGION": "West" }
  } } }
}
```

After a restart, the index reads `scoped_orders` for the West only. `storefront.malloy`'s
`order_items` does not use `REGION`, so it is still read whole:

| `dimensional_value` search | scoped to `scoped_orders` | scoped to `order_items` |
| -------------------------- | ------------------------- | ----------------------- |
| `Denver` (a West city)     | found                     | found                   |
| `Miami` (a South city)     | not found                 | found                   |

**To narrow a source the model does not filter**, add the filter to the model first: declare a given
with a default that keeps every row, and filter on it.

```malloy
##! experimental.givens
given: REGION :: filter<string> is f''

source: scoped_orders is order_items extend {
  where: region ~ $REGION
}
```

The default matters. The filter applies to every query, not only to the index, so a given with no
default makes every query that does not pass it fail. With `f''`, a caller who passes nothing sees
every row, and only your local index reads the slice you listed.

**Each value can be one value or a list.** `{ "REGION": ["West", "South"] }` reads each listed value
separately and keeps the values from both. Several givens are read in every combination of their
values, at most 50 combinations per package.

**What each kind of source does with a listed given:**

| The source's model                                | Nothing listed                   | A value listed                                                                                |
| ------------------------------------------------- | -------------------------------- | --------------------------------------------------------------------------------------------- |
| Does not use the given                            | read whole                       | read whole                                                                                    |
| Filters on it with `where:`, given has a default  | read with the default            | read with the listed value; every caller sees the values                                      |
| Filters on it with `where:`, given has no default | skipped; the server log says why | read with the listed value; every caller sees the values                                      |
| Gated by `#(access_filter) column = $GIVEN`       | skipped; the server log says why | read through the gate; a caller sees a value only when its `givens` name the same given value |
| Locked with `#(authorize)`                        | skipped                          | read with the listed givens; the lock is checked again for each caller                        |

The [Access](#dimension-value-search) list above has the full rules for gated sources.

**Things that catch people:**

- **Write the value the way the data stores it.** A value that matches no rows reads nothing, and
  nothing warns you. If the column holds `Colorado`, the value `CO` indexes no values for that source.
- **Changing the setting takes a restart.** `--init` is not needed. A restart reads only what
  changed: one more listed value reads only that value.
- **The first search after a restart can come back empty** while the index builds. Search again after
  a few seconds.
- **Every read counts against the build's 5-minute budget.** List only the values you are working on.
  On one large production model, two values of one given took 160 seconds to read.

## Semantic ranking for `search_database_schema`

`search_database_schema` searches a configured connection's schema, so an agent can find the
right tables in a database it has never seen and start a model from them. Its ranking is lexical by
default and needs no configuration, no API key, and no network.

Semantic ranking is opt-in and needs **two** variables set, not one: `PUBLISHER_RETRIEVAL_EMBEDDING_API_KEY` **and**
`PUBLISHER_RETRIEVAL_EMBEDDING_CONNECTION_SCHEMA_INDEXING_ENABLED=true`. That is deliberate. The API key on its own authorises
embedding your own model text, which is already on your disk. A database's table and column names are
your customer's, and turning on semantic `get_context` should not quietly start sending them to
a third party. Setting the second variable is how you say you meant to.

What to know before turning it on:

- What leaves the machine: the schema (or dataset) name, table names, column names, column types,
  and the query strings agents pass to the tool. **Never any row values**: no value from a row is
  returned, logged or embedded. (One nuance, since this section is the one an auditor quotes: for a
  DuckDB connection over CSV or JSON files, DuckDB's own type sniffer reads the head of the file to
  infer column types. That inference happens in your warehouse and only its column names and types
  leave; no cell value is returned or sent anywhere.) Point `PUBLISHER_RETRIEVAL_EMBEDDING_BASE_URL` at a local OpenAI-compatible server
  (Ollama, vLLM) to keep even the names on-machine.
- What it buys you: lexical ranking only matches tables that share words with the question, so
  "website visits" does not find `web_session_events` and "newsletter blasts" does not find
  `marketing_email_campaigns`. Embedding similarity matches those by meaning. On the eval fixture,
  lexical scores 6/10 at recall@3, missing exactly the four questions that share no words with
  their table.
- Storage: schema vectors are held **in memory only**, keyed per connection and schema and
  invalidated by a fingerprint over the tables and their columns. The key is the environment,
  connection and schema (plus the package, for the per-package `duckdb` sandbox). At most a few
  schemas are held at once, least-recently-used evicted. They are not written to
  `publisher.db`, so a restart re-embeds a schema the first time it is searched again.
- Failure behavior: if the endpoint is down, times out, or rejects the key, ranking falls back to
  lexical (with a warning in the server log) and retries after a cool-down. A schema's tables are
  embedded inside the search call, in requests of up to 256 tables, each under
  `retrieval.embedding.timeoutMs` and without retries, so a raised value also lets that call wait
  longer before it ranks lexically. A schema with more than
  5,000 tables is not embedded and stays lexical; lexical is not the cheaper branch, it just
  needs no provider. Its index is built once per schema and cached, so the cost lands on the first
  search after a schema changes rather than on every search. A search response carries a `retrieval` field (`"semantic"` or `"lexical"`), the same key `get_context` uses, so you can tell which
  one answered; a plain listing does no ranking and carries none.
- To measure the difference yourself, including the A/B against the lexical baseline, see the eval
  script header in `packages/server/scripts/schema_search_eval.ts`.

## Operational tuning: OOM guards

The publisher exports OpenTelemetry metrics (under the `publisher` meter) so the OOM guardrails above
can be observed and tuned in production. The most useful series for this work:

| Metric                                                                                        | Type           | Use                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| --------------------------------------------------------------------------------------------- | -------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `publisher_query_cap_exceeded_total{cap_type,source}`                                         | Counter        | 413 firings for an oversized response. Pivot by `cap_type` and `source`; see the note below.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| `publisher_unhandled_rejection_total`                                                         | Counter        | An unhandled promise rejection, from a connection driver or Publisher's own code (including a package-load worker), logged instead of crashing the process. Any sustained rate is worth a look at the logs.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| `publisher_max_query_rows`, `publisher_max_response_bytes`                                    | Gauges         | Live values of the corresponding env vars (and `-1` on misconfig).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| `publisher_query_admission_rejections_total{environment}`                                     | Counter        | 503s from the memory governor at the query layer. Hot environments stand out via the label.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| `publisher_package_admission_rejections_total{environment,reason}`                            | Counter        | 503s from the memory governor at the package-load layer.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| `publisher_query_timeout_total{timeout_ms}`, `publisher_query_timeout_ms`                     | Counter, gauge | 504 firings and the live `PUBLISHER_QUERY_TIMEOUT_MS` value.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| `publisher_query_cancelled_total{reason,surface,dialect,cancelled_at_driver}`                 | Counter        | Queries cancelled before they answered: `reason` is `timeout` (a 504) or `client` (the caller went away; recorded as 499). `surface` is `model` (the REST model query route), `mcp` (MCP `execute_query`, the report panel and `get_context`'s value lookups) or `connection_sql` (`sqlQuery`, `sqlSource`, `sqlTemporaryTable`). `dialect` is the connection's Malloy dialect (`unknown` when it could not be read). `cancelled_at_driver` is `true` when the statement's driver supports cancel and was asked to cancel it (DuckDB interrupted by Publisher, or the abort handed to Snowflake, BigQuery, Databricks or SQL Server, or the session broker's cancel to Postgres). It does not confirm that the database stopped the statement: one that had already finished, or a cancel the database ignored, still counts `true`; an exact count needs a per-driver hook in `@malloydata/db-*` that reports the cancel's outcome. `false` means no cancel was asked for: the statement ran on, and Publisher either waited for it to end (a driver whose `runSQL` ignores the abort: MySQL, Trino) or answered without it (`sqlSource`, `sqlTemporaryTable`); see [cancelling a running query](#cancelling-a-running-query). |
| `publisher_query_concurrency_rejections_total{http.route,limit}`                              | Counter        | 503s from the per-pod concurrency cap, labeled by route: an HTTP route, including `compile` and `sqlSource`, or an MCP tool (`mcp:executeQuery`, `mcp:compile`).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| `publisher_load_rejections_total{cause}`                                                      | Counter        | 503 `LOAD_BUSY` and 409 `LOAD_IN_PROGRESS` from the admin API's table writes (loads, `{source}` PUTs, defines and compactions), by cause: `slot` (no load slot freed within 60 seconds), `lock` (the table is locked by another write), `lost` (the lock's connection was lost), `predecessor` (an earlier write's catalog connection would not end, whether or not the request has an `Idempotency-Key`) or `in_progress` (a send of the same `Idempotency-Key` was still running when the 30-second wait ended).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| `publisher_query_active_slots`, `publisher_query_max_slots`                                   | Gauges         | Live in-flight slot count and cap — render utilization as `active / max`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| `publisher_process_rss_bytes`, `publisher_heap_size_limit_bytes`, `publisher_heap_used_bytes` | Gauges         | Process RSS, V8 heap ceiling (`--max-old-space-size`), V8 used heap.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| `publisher_memory_backpressure_active`, `_activations_total`                                  | Gauge, counter | Current governor state and historical activations.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| `publisher_memory_native_bytes`                                                               | Gauge          | RSS less the JS heap in use: what native allocators (DuckDB, the runtime) hold. When it, not `publisher_heap_used_bytes`, is what crossed the high-water mark, refusing work frees nothing.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| `publisher_memory_pressure_source{source}`                                                    | Gauge          | `1` for what holds the memory while back-pressure is active, `native` or `heap`, `0` for the other; both `0` when back-pressure is off.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| `publisher_memory_stuck`                                                                      | Gauge          | `1` while the governor is [stuck](deployment.md#a-memory-governor-stuck-on-native-memory) and `/health/readiness` fails. Alert on it.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| `http_server_requests_total{http.status_code}`                                                | Counter        | Coarse 413/503/504 totals — pair with the dedicated counters above for per-cause breakdown.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |

`cap_type` says what to do about a 413: `rows` and `bytes` mean that cap was exceeded, so
raising it is an option, while `unserializable` means the response could not be turned into JSON
at all and no cap raise fixes it. `unserializable` is never emitted for `source: connection_sql`,
which has no such guard on its own path. The 413's body carries the same value as `capType`, so a
caller can tell the caps apart without parsing the message.

### Cancelling a running query

A query whose caller goes away (a closed tab, a superseded dashboard tile, a router that drops the
connection, a cancelled MCP call) or that exceeds `PUBLISHER_QUERY_TIMEOUT_MS` is cancelled, never
answered late: a timeout answers `504` and a disconnect is recorded as `499` (its access record says
`cancelled`), even when the database finishes the statement anyway. Whether the statement itself
stops depends on the driver:

| Dialect                                     | The running statement on a disconnect or timeout                                                                                                                                                                                                |
| ------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| DuckDB (and DuckLake, MotherDuck)           | Interrupted. Publisher calls DuckDB's `interrupt()` on the statement's own native connection, so no other statement is touched, and the connection serves the next statement at once. A statement still waiting for its connection never runs   |
| Snowflake, BigQuery, Databricks, SQL Server | Cancelled by the driver                                                                                                                                                                                                                         |
| Postgres                                    | Cancelled on the database. Every Postgres statement runs on a session the [session broker](connections.md#sizing-database-sessions) lends, and the broker sends Postgres a cancel request for it, then closes that session rather than reuse it |
| MySQL, Trino                                | Runs to its end: their drivers' `runSQL` ignores the abort, so Publisher waits for the statement to finish and then answers `504` (or records the disconnect). It needs a cancel upstream in `@malloydata/db-mysql` and `@malloydata/db-trino`  |

This covers the model query route, MCP `execute_query` and the report panel, and the raw SQL routes
`sqlQuery`, `sqlSource` and `sqlTemporaryTable`. `sqlSource` and `sqlTemporaryTable` run a driver call
that takes no abort, so only DuckDB and Postgres stop their statement (Postgres's on its brokered
session, cancelled as above); elsewhere Publisher stops waiting and
answers at the deadline or the disconnect while the database finishes. That request keeps its
concurrency slot (`PUBLISHER_QUERY_MAX_CONCURRENT`), and counts as in flight for the memory
governor, until the database call settles, so work still running in the database is never
invisible to either. The hold is bounded: a call still unsettled twice `PUBLISHER_QUERY_TIMEOUT_MS`
after it started (twice the 5-minute default when the timeout is `0`), such as one on a dead
connection, is let go with a warning naming the route, dialect and elapsed time, so a hung call
cannot pin the pod at the cap or keep the memory governor from reading the process as idle. The
statement may still be running in the database then. Where the statement runs to its end, a `504` does not
mean it was undone: a raw write may have been applied. `publisher_query_cancelled_total` counts each
one, with `cancelled_at_driver` saying whether the driver was asked to cancel the statement (not
whether the cancel took effect).

## Core operation metrics, logs and traces

Under the same `publisher` meter, with bounded labels.

| Metric                                                                                                        | Type               | What it counts                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| ------------------------------------------------------------------------------------------------------------- | ------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `malloy_model_query_duration{malloy.model.query.status,…}`                                                    | Histogram          | Every model query. `status` is `success`, `error` (it compiled and failed), or `rejected` (malformed before anything compiled: on REST and MCP alike, a request whose shape the one ad-hoc rule refuses, counted only once the surface check and `#(authorize)` admit the request, so a path that names no served model, a file off the surface or a source whose `#(authorize)` denies the caller adds no `rejected` sample; a row-level `#(access_filter)` is decided after it). The other labels are `malloy.model.path`, `malloy.package`, `malloy.environment`, `malloy.model.query.connection`, `malloy.model.query.served_from` and `malloy.materialization.mode`, and `malloy_model_query_scanned_bytes` carries the same set. The query or view name and the source name are on the `publisher.query` span (`malloy.model.query.name`, `malloy.model.query.source`), not on the metrics. |
| `publisher_mcp_tool_calls_total{tool,outcome}`, `publisher_mcp_tool_duration_ms`                              | Counter, histogram | Every MCP tool call: `ok`, `error` (`isError`), `exception` (threw), or `cancelled` (the client cancelled).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| `publisher_compiles_total{scope,outcome}`, `publisher_compile_duration_ms`                                    | Counter, histogram | Compile requests from REST and MCP alike: `success`, `error` (answered with error problems), or `refused` (threw).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| `publisher_packages{state}`                                                                                   | Gauge              | Package copies and packages by state, summed over environments. Label: state. 'serving' counts compiled copies in memory: each unversioned package copy plus each loaded published version, so two loaded versions of one package count 2. 'failed' counts packages whose load failed. 'stale' counts packages serving an older model than their files: a reload failed, or a recompile kept a file's last good model because a table under it changed. A stale package also counts as serving.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| `publisher_package_reloads_total{trigger,outcome}`                                                            | Counter            | Reloads by `rest`, `mcp` or `watch`, `success`, `failed` or `cancelled`. A failed one leaves the previous model serving; a `cancelled` one is a reload its client went away from, which leaves it serving too.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| `publisher_package_reload_duration_ms{outcome}`                                                               | Histogram          | A reload recompiling a package from disk: `success` or `failed`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| `publisher_package_install_duration_ms{outcome}`                                                              | Histogram          | An install (download, load, swap): the reinstall a reload does for a package an earlier release installed from a location. `success` or `failed`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| `publisher_connection_operations_total{operation,type,outcome}`                                               | Counter            | Connection `create`, `update`, `delete` and `test`. A test that runs and cannot connect is `failed`; anything that threw is `refused`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| `publisher_connection_operation_duration_ms{operation,type,outcome}`                                          | Histogram          | How long each of those connection operations took, with the same labels.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| `publisher_connection_save_failures_total{path}`                                                              | Counter            | Environment saves whose connection rows did not all save: on a `request` (it then fails), or at `boot` or on a read's `load` or `reload` (it still loads).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| `publisher_retrieval_purge_failures_total{scope}`                                                             | Counter            | Deletes of the retrieval rows (search index, stored warehouse values) of a deleted `package` or `environment` that failed, leaving them behind. The delete itself still completes.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| `publisher_duckdb_instance_deaths_total`                                                                      | Counter            | DuckDB instances a fatal (`INTERNAL` or `FATAL`) error invalidated. Most recover in-process; see [a connection Publisher cannot recover](deployment.md#a-connection-publisher-cannot-recover).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| `publisher_duckdb_instance_abandons_total{cause}`                                                             | Counter            | Dead instances kept for good because DuckDB cannot free them safely: `cause` is `failed_disconnect` or `failed_close`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| `publisher_duckdb_abandoned_instances`                                                                        | Gauge              | Dead instances kept for good now, each a leaked pool and buffers. Past four, a connection whose instance dies is held down until a restart.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| `publisher_duckdb_instances{owner}`                                                                           | Gauge              | Open DuckDB instances by the `owner` of their scope: `environment`, `destination`, `package` (one sandbox per loaded package version that opened one), `session` or `unscoped`. All are in the main thread; package-load workers open none.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| `publisher_duckdb_memory_bytes{owner}`                                                                        | Gauge              | Memory DuckDB's buffer manager holds in those instances (the sum of `memory_usage_bytes` over `duckdb_memory()`), by the same `owner`. Read at most once per 10s, each instance on a fresh connection, starting no instance after 2s. An instance busy with a query, or one the read did not reach in time, counts at its last reading. A dead or closing instance, and one that attached a catalog (DuckLake, MotherDuck), is never read. An owner with no open instance reads 0, and an owner none of whose instances has any reading is absent rather than 0, since its memory is unknown. DuckDB's fixed per-instance cost is outside it.                                                                                                                                                                                                                                                     |
| `publisher_duckdb_memory_unread_instances{owner}`                                                             | Gauge              | Instances the last memory read did not read: counted at an earlier reading (busy, past the budget, failed) or not at all (a catalog, dead, closing). Non-zero says that owner's bytes are stale or partial.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| `publisher_duckdb_package_sandboxes{last_query}`, `publisher_duckdb_package_sandbox_memory_bytes{last_query}` | Gauge              | Open package sandboxes and their memory, by when one last served a query: `never` (only its own upkeep: setup, the load, the probe of the package's data files, compiles and Publisher's value-index reads), `under_1h` or `over_1h`. `over_1h` is what closing idle sandboxes would free.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| `publisher_duckdb_sandbox_opens_total{trigger}`                                                               | Counter            | Package sandboxes opened, by what looked one up first: `read_databases` (the load's probe of the package's `.parquet`, `.csv` and `.xlsx` files), `named_duckdb`, `unnamed_default`, `connection_route` (the connection routes, REST or MCP) or `other`. A sandbox that joins an instance already open is not counted.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| `publisher_duckdb_instance_replacements_total`                                                                | Counter            | Attempts to retire a connection and replace it after its instance died, or after an open was refused while the dead instance drained.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| `publisher_duckdb_refusals_total{reason}`                                                                     | Counter            | Answers refused because of a lost or replaced instance, or a connection whose own setup crashes DuckDB, over REST and MCP, by the `reason` code the caller got: `CONNECTION_REPLACING` (a replaced instance, or a lost DuckLake catalog), `CONNECTION_UNRECOVERABLE`, `CONNECTION_SETUP_CRASHED` or `STORE_UNRECOVERABLE`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| `publisher_interrupted_run_sweep_failures_total`                                                              | Counter            | Sweeps of interrupted or lease-expired materialization runs that threw: at startup, and on the periodic tick. The server keeps running, logging the error, and the next tick tries again.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| `publisher_mcp_row_limit_hits_total`                                                                          | Counter            | `execute_query` answers that landed on the server's default row limit, so the agent saw a sample.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| `publisher_store_opens_total{previous_close}`                                                                 | Counter            | Opens of `publisher.db` by how the previous process left it: `none` (a new store), `no_wal` (no write-ahead log beside it: a store that was closed, or a copy that took `publisher.db` without the log it still needed, which look the same), `unclean` (its write-ahead log still there: a crash, a SIGKILL, or a shutdown that did not reach the close). Every label is seeded at 0. The open is counted at boot, before the first scrape, so on a new pod the series starts at 1 and `increase()` misses it: read `{previous_close="unclean"} > 0`. An `unclean` open after a planned restart means shutdown is not reaching the close.                                                                                                                                                                                                                                                        |
| `publisher_store_backend{backend}`                                                                            | Gauge              | `1`, labelled `backend`: where the store's records live, `duckdb` (`publisher.db`) or `postgres` (`store.postgresUrl`). Emitted on every server.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| `publisher_store_reachable{backend}`                                                                          | Gauge              | `1` while the store answers, `0` while its Postgres database (`store.postgresUrl`) cannot be reached and readiness fails; always `1` on `publisher.db`. Labelled `backend`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| `publisher_store_unreachable_total{backend}`                                                                  | Counter            | Times the store's Postgres database became unreachable: one per outage, logged as `store_unreachable` at `warn`, with `store_reachable` at `info` when it answers again. Labelled `backend` and seeded at `0` for the store in use, so it stays `0` on `publisher.db`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| `publisher_store_recreations_total{reason}`                                                                   | Counter            | Boots that set `publisher.db` aside to recreate it (`store.onUnusable=recreate`), by `reason`: `too_new` or `unreadable` (the reasons `recreate` acts on; `migration_changed` and `schema_mismatch` are seeded and stay 0). Every reason is seeded at 0 on each boot. A process counts at most one, at boot and before its first scrape, so a recreation on a new pod (a rollback replaces it) starts its series at 1, which `increase()` reads as 0: alert on `publisher_store_recreations_total > 0`. Any recreation means a server lost what was created through its API.                                                                                                                                                                                                                                                                                                                      |

Materialization, serving from stored tables and the router have their own table, under
[Materialization metrics](#materialization-metrics).

Every REST error is logged once: a 4xx at `warn` (`Request refused`, with the path and status), a 5xx
at `error`. Each MCP tool call logs one `MCP tool call` line at `info` with the tool, outcome and
duration; per-request transport detail is at `debug`.

A materialization run logs `materialization.run.started` and `materialization.run.finished` (`info`;
`warn` when partial, `error` when failed), and each source it builds `materialization.build.finished`
or `materialization.build.failed` (`warn`; `error` when nothing recognized the failure). An
extract's `materialization.build.finished` also carries `storedTable`: its table's live Parquet
`files`, and their `bytes` (data and delete files) as the DuckLake catalog records them, read in one
catalog query on the build's own session. Each source
the eligibility gate refuses logs `materialization.build.refused` with the refusal's `reason` code
(`warn` on an orchestrated run, `info` on an auto-run). Each carries `runId`, the run's id, to join
it to the run's record, which holds the failure's or the refusal's message: the log carries only its
code, since a driver's message can quote SQL or a value.

A reclaim pass that dropped or kept a table logs `materialization.reclaim.finished`
(`info`; `warn` when a drop failed) with its `pass` (`retired_runs`, `renamed`,
`version_archived`, `owed`, `version_deleted`, `package_deleted`, `startup`, `swept`), the package and run it reclaimed for,
and how many tables it `dropped`, `failed` to drop and `kept`, and its `durationMs`. A
simulated materialization logs `materialization.simulation.finished` once per simulated build, with
`environmentName`, `packageName`, the `tables` it predicted, how many reads it made (`read`), how
many never answered (`unread`: they failed, or never started once its budget was spent), how many
ran out of time (`timedOut`), and its `durationMs`.

The standalone scheduler logs `materialization.schedule.started` (`intervalMs`), and for each
package or version it sweeps `materialization.schedule.fired` (`info`),
`materialization.schedule.skipped` with a `reason` (`run_active`, a run was already active, at
`warn`; `publisher_json_unreadable` at `warn`; `invalid_policy` and `invalid_cron` at `debug`),
`materialization.schedule.failed`, `materialization.schedule.sweep_failed` with a `stage`
(`list_versions`, `read_latest` or `package`), and `materialization.schedule.armed_from_now` (its
last fire could not be read), each `warn` with the error's `code`. At `read_latest` a package's
`latest` could not be read, so its package-scoped schedule follows its newest active version for
that sweep.

Every materialization log line names the same things by the same fields: `runId` (the run),
`destinationName` (an extract's storage destination), `code` (an error's code, where one is logged, on
most lines; the message stays on the run's record, and the release notes list the lines that
still carry error text), `environmentName` and `packageName`.

With `OTEL_EXPORTER_OTLP_ENDPOINT` set, queries are traced as a `publisher.query` span (package,
model path, and for a query that reached a stored table `malloy.model.query.served_from`,
`malloy.materialization.mode` and `malloy.model.query.measured_on`, the query metrics' names) with `publisher.query.execute` beneath it, and compiles as
`publisher.compile`. Every package load is a `publisher.package.load` span (environment, package,
whether it was a dry run), and an in-place reload wraps its load in `publisher.package.reload`. Each
MCP tool call is a `publisher.mcp.tool` span carrying `mcp.tool.name` and `mcp.tool.outcome` (`ok`,
`error`, `cancelled`, or absent when it threw, which marks the span an error). A materialization
run is a `publisher.materialization.build` span (package, build id, and `publisher.materialization.run_mode`, `auto` or `orchestrated`; `publisher.materialization.mode` before 0.19), with one
`publisher.materialization.build_source` span per persist source it builds. They nest under the HTTP
spans auto-instrumentation creates.

Spans from the database client instrumentations (`pg`, `mysql2`, `tedious` and the others in
OpenTelemetry's auto set) carry no SQL statement text unless `tracing.sqlStatementsEnabled`
(`PUBLISHER_TRACING_SQL_STATEMENTS_ENABLED`) is on: `db.query.text` and the older `db.statement`
are dropped before a span is exported, a failed statement's error text is reduced to the error's
code (`database error (code: …)`), since a driver's message can quote the statement's values, and
the span's name is cut to the SQL operation. On, the statement and the driver's error text are kept,
with credentials masked as a log line's are. Query parameter values (`db.query.parameter.*`,
`db.operation.parameter.*`, `db.postgresql.values`, `db.mysql.values`) are never exported. The error
text any other span records is masked as a log line's is.

Each query, MCP tool call, materialization build and run is also an OpenTelemetry log record on the
`publisher.events` logger (`publisher.query`, `publisher.tool_call`, `publisher.build`,
`publisher.build_run`), carrying the span it was written in. With `OTEL_EXPORTER_OTLP_ENDPOINT` set,
a collector receives them; with `PUBLISHER_LOGS_ENABLED` on, the same records are written to the
[logs store](local-state.md#the-logs-store). With neither, no span or record leaves the process.

### HTTP requests

Every request is measured twice, by two different series that are easy to confuse:

- `http_server_request_duration_ms{http.method,http.route,http.status_code}`, a histogram in
  milliseconds with buckets up to 60 s, and `http_server_requests_total` with the same labels.
  Publisher records these itself. `http.route` is the Express route the request matched, never
  its raw path; a request that matched none (a static file, a Console page, a 404) is
  `unmatched`. Health probes and `/metrics` are left out. Build dashboards and alerts on these.
- `http_server_request_duration`, a histogram in **seconds** from OpenTelemetry's HTTP
  instrumentation, with semantic-convention labels (`http_request_method`,
  `http_response_status_code`, `http_route`) and OpenTelemetry's buckets, which stop at 10 s. It is
  there for tooling that expects the standard name, and only where that instrumentation can hook
  the server: under Node (`npx`). Under Bun (`npm start`, the Docker image) it never appears, and
  neither does the HTTP span the traces above nest under.

### The access log

Each request other than a probe or a scrape writes one line at `info`, its message the method and
URL. Its fields:

| Field        | Meaning                                                                                                                                                                                                                                                                                                        |
| ------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `statusCode` | The response status.                                                                                                                                                                                                                                                                                           |
| `durationMs` | Time to the response's last byte, in milliseconds, as a number.                                                                                                                                                                                                                                                |
| `duration`   | The same, formatted (`12.34ms`, `1.23s`). Kept for existing readers; query on `durationMs`.                                                                                                                                                                                                                    |
| `params`     | The route parameters.                                                                                                                                                                                                                                                                                          |
| `query`      | The query-string parameters.                                                                                                                                                                                                                                                                                   |
| `traceId`    | The request's trace: the HTTP span's, which continues an incoming `traceparent`, else the `traceparent` header's own. Absent when there is neither.                                                                                                                                                            |
| `payload`    | The request body, **only when `PUBLISHER_LOGGING_LEVEL` is `debug`** (the default) or `silly`. Credential fields are masked by key name; query text and given values are not, so a production log at `info` leaves the body out. A body over 2048 characters of JSON is logged as `{truncated, length, head}`. |
| `response`   | The response body, under the same rule: only at `debug` or `silly`, unless `PUBLISHER_LOGGING_RESPONSE_BODIES_ENABLED=false` turns it off. It holds query result rows. Masked and truncated the same way.                                                                                                      |

## Materialization metrics

Under the same `publisher` meter. Every label is a closed list; none is a package, environment,
source, model, table, destination, connection or query.

| Metric | Type | What it counts |
| --- | --- | --- |
| `publisher_materialization_runs_total{mode,outcome}` | Counter | Runs finished. `mode`: `auto` or `orchestrated`; `outcome`: `success`, `partial` (a manifest committed with some sources failed), `failed`, `cancelled`, `swept` (a run no process was running, failed by the lease sweep or by the sweep at the next start). |
| `publisher_materialization_run_duration_ms{mode,outcome}` | Histogram | How long each of those runs took, with the same labels. |
| `publisher_materialization_build_total{kind,tier,outcome,failure_class}` | Counter | One per source per run. `kind`: `materialize`, `persist`, `rollup`, `view`, `query` (a persisted named query), `pair`, `extract` (an extract's generation); `tier`: `database` (the source's own connection's database) or `extract` (an extract's generation, in its storage destination); `outcome`: `built`, `reused`, `refused`, `failed`, `cancelled`; `failure_class`: `none` unless failed, else `deterministic`, `transient`, `unclassified` or `billed_read_lost` (the read was charged and its rows were not captured). |
| `publisher_materialization_build_duration_ms{kind,tier,method}` | Histogram | How long each source build ran (`method` `full` or `delta`), failed ones included; a skipped incremental refresh is not timed. |
| `publisher_materialization_build_read_bytes{tier}` | Histogram | Warehouse bytes a build scanned, when the warehouse reported a count. `tier` as on `build_total`. |
| `publisher_materialization_incremental_step_total{mechanism,step,reason}` | Counter | Refreshes of a `refresh="incremental"` stored table (`mechanism` `stored`) or extract (`mechanism` `extract`, from 0.27; before, only stored tables were counted, with no `mechanism` label): `delta` (`reason` `none`, from 0.19; absent before), `seed` (a full rebuild or full generation, with why) or `skip` (with why). One `reason` vocabulary covers both mechanisms. A seed's `reason` is `forced` (a reseed asked for, or a host's full order of an extract), `no_boundary`, `lineage_changed`, `address_scheme_changed` (from 0.28: its boundary was recorded under a stored address from before the text address, `publisher-stored/1`, so it reseeds once with the same values; no reason to re-embed an index over it), `table_renamed`, `merge_unsupported`, `table_unreadable`, `table_emptied`, `shape_mismatch`, `ledger_entry_malformed` (the host's echoed `buildInstructions.ledger` entry for the table was malformed and dropped, as against `no_boundary`, where it sent none), `plan_error`, `merge_key_not_unique` (a merge's delta read one `merge_key=` value on two rows of the source), `table_rebuilt_since_ledger` (from 0.28: the table's build stamp names a newer build than the one its recorded boundary describes, so a delta from that boundary could write a key twice), `upstream_generation_skipped` (an incremental extension that cannot prove which build of its parent's table it last read, or that the parent reached that build by deltas alone since) or `upstream_watermark_differs` (an incremental extension on another watermark than its incremental parent's, whose parent's table changed), and for an extract also `head_mismatch` (its prior generation is no longer its table's head) or `base_snapshot_missing` (its prior generation's snapshot or table is gone); an extract that reads another extract or a stored table is `upstream_generation_skipped`, and one whose merge key is null or repeats is `merge_key_not_unique`. A skip's is `frontier_unreadable` or `not_advanced`. `ledger_unreadable` and `ledger_unheld`, retired in 0.27 with the per-process ledger and never counted, are removed in 0.28. |
| `publisher_materialization_key_check_total{kind,outcome}` | Counter | Key checks a run made. `kind`: `inline_join` (an inlined join_one's key; `not_unique` fails the build), `rollup`, `parent` (a query source's primary key beside a rollup), `grain_join` (the key of a join_one a rollup's grain reads, over the joined source), `pair_leaf` (a pair table's leaf key); `outcome`: `unique`, `not_unique`, `not_run`, `reused` (a pass the run held still described the table). Outside `inline_join`, `not_unique` and `not_run` leave the key repeated or unknown, so queries that need it unique are answered live. |
| `publisher_materialization_eligibility_refused_total{reason}` | Counter | Valid declarations not built, every mechanism (`#@ persist`, `#(materialize)`, a persisted view or query, a rollup): once per declaration each time a plan is adopted (a load, a re-derivation after a connection edit, a run's check of its own plan), and the refusals only a run finds, by its `RefusedSource.reason`. |
| `publisher_materialization_build_plan_compute_duration_ms{computed_in}` | Histogram | Deriving a package's build plan at load, in the package-load `worker` or on the `main_thread`. |
| `publisher_materialization_build_plan_compute_failed_total` | Counter | Loads whose build plan failed to compute; every database source of that package answers live until a load succeeds. |
| `publisher_materialization_auto_load_total{outcome}` | Counter | An auto-run binding its new manifest to the package: `success` or `failed` (the tables were built and are not served until the next reload). |
| `publisher_materialization_connection_digest_skipped_total` | Counter | Connection digests left out of a build plan because the connection did not resolve. |
| `publisher_materialization_manifest_bind_degraded_total` | Counter | Manifest entries bound with an unquoted table path because their connection could not be resolved. |
| `publisher_materialization_shared_address_instructions_total` | Counter | Content addresses a host instructed into more than one table. Wasteful, not wrong. |
| `publisher_materialization_table_collision_total` | Counter | Two definitions writing one table. Always refused before any write. Alert on it. |
| `publisher_materialization_not_rerooted_total{tier}` | Counter | Bound materialized sources a model's served copy holds and leaves as written for no named reason (serve verdict reason `not_rerooted`), so their queries are answered live: a Publisher defect, not an author's mistake. Once per source per compile of a served copy that leaves it, beside one WARN log naming `environmentName`, `packageName`, `sourceName` and the models. `tier`: `database`, the only tier a served copy re-roots. Any non-zero count is worth reporting. |
| `publisher_materialization_incompatible_detected_total{trigger,code}` | Counter | Bound tables a bind's catalog read (`trigger` `bind`), or a standalone run's read of the tables it would carry (`run`), found no longer matching the column contract their build recorded, so they answer live until rebuilt. `code`: `column_gone`, `column_retyped`, `collation_changed`, `declared_moved` (a `.sql()` or substituted table's source now declares another type), else `other`. A failed read is never counted here. |
| `publisher_materialization_contract_capture_total{tier,outcome}` | Counter | Column contracts a build captured over the table it wrote: `captured` or `unread` (no contract recorded, so the table is not served from until it is rebuilt). |
| `publisher_materialization_drop_tables_total{outcome,tier,occasion}` | Counter | Tables dropped: `success` or `failed`, `tier` `database` or `extract` (an extract's generation in a storage destination, or a table an older release recorded there; `storage` before this release, and the label was `engine`, with `in_warehouse`, before 0.15), and `occasion` `reclaim` (Publisher dropped it: a failed run's tables, a table a readable name replaced, an archived or deleted version's, an extract generation `auto` mode's retention rule superseded) or `caller` (from 0.16.0: a caller dropped a package's materialized database table through [`DELETE …/materializedTables/{tableName}`](materialization.md#the-drop-route), after its checks passed; a refused drop is not counted). |
| `publisher_materialization_scheduled_fires_total{outcome}` | Counter | The standalone scheduler firing a package's `materialization.schedule`: `fired` (a run started), `retried` (a run started that retries the occurrence's failed run), `held` (the occurrence waits, counted once per hold, for the run in its slot or for the runs in flight to drop under `materialization.schedulerMaxRuns`), `conflict` (refused because a host owns the package, or a table another run writes) or `error`. |
| `publisher_materialization_scheduler_fires_skipped_total` | Counter | Standalone-scheduler fires skipped because the schedule came due again while its previous fire's create was still running (a version compiles when its cron comes due, so a fire can outlast `materialization.schedulerIntervalMs`); a run that holds the slot is counted `held` on `publisher_materialization_scheduled_fires_total` instead. A schedule never fires twice at once, and the others fire as usual. A run of skips for one schedule means its fire is stuck: no timeout clears it, because the fire may still be running. The first skip logs `skipped a due schedule` at `warn` with the package, version and `runningForMs`, and a `has finished` warning follows when the fire returns; a fire that never does needs a restart to fire that schedule again. |
| `publisher_materialization_schedules{state}` | Gauge | Standalone-scheduler schedules in each state, every state reported, `0` when none is in it: the states a package's `materializationSchedule.state` reports, `armed`, `due`, `held` (behind the run in its slot, or the cap on runs in flight), `stuck` and `disarmed`, and `failing` beside them. `stuck`: one run has held the schedule's slot through two of its cron's occurrences and has not settled (logged once as `materialization.schedule.stuck`); the run is not stopped. `failing`: its last 3 fires or more failed in a row (logged once as `materialization.schedule.failing`); it keeps firing on its cron. |
| `publisher_materialization_upstream_read_unchecked_total{build}` | Counter | Stored upstream tables a build read unchecked, one per upstream per build: a host's reference carried no `nativeSchema`, so the table could not be checked against the column types its build recorded. `build` is `chained` (a build over the upstream) or `rollup` (a database rollup over its stored base). Was `publisher_materialization_upstream_recompute_total{reason,build,outcome}` before 0.19, whose `reason` and `outcome` labels each had one value. |
| `publisher_annotation_findings_total{code,severity}` | Counter | Coded findings on authored annotations, once per accepted load: `code` the finding's code (a closed list; a code the list does not name is counted `other`), `severity` `error` (which fails the load) or `warn`. |
| `publisher_served_copy_bind_total{scope,outcome,reason}` | Counter | Each manifest bind (`bound`, `failed`, `timeout`, or `unchanged` for a rebind of the manifest already bound, which reads and commits nothing) and each source entry it `bound` or `declined`, with the reason (`build_plan_unavailable`, `refused`, `missing_table`, `unquotable_name` for a manifest entry whose table name its dialect cannot read or quote, `connection_mismatch` for one built on another connection than its sources read, and `address_moved` for one whose `builtAddress` is not the address it is filed under), once per stored table per bind. The served copy's outcomes moved to `publisher_served_copy_outcome_total` in 0.19. |
| `publisher_served_copy_outcome_total{outcome,reason}` | Counter | Sources a model's served copy does not serve whole: `partial` (served, with an inlined join read as written) or `declined`, with the served copy's reason, as its package warning. Once per source per model per compile of its copy, so a source two models read is counted by each. A copy compiles at each bind that moves its tables, at a freshness edge, and again after anything drops it (a storage-destination change, a DuckLake destination reopened, the destinations attached again on a version load or reload), so a rate of it is not a rate of binds: one destination change counts every declined source of every package and loaded version once more. |
| `publisher_query_route_total{leg,outcome,reason}` | Counter | Each serving leg the router considered for a query (`leg` `query` is a persisted named query): `used`, `skipped` with the path report's reason, `fallback` (`READ_FAILED`), or `denied` (from 0.19: governance refused the answer the leg chose, so the query was refused; reason `NONE`), plus `live` when live answered, or `extract` in its place when the query's run read an extract. `leg` is `view`, `query`, `rollup`, `served` (the served copy; `materialized` from 0.15 until 0.19), `live` or `extract`. Not counted under simulated materialization. |
| `publisher_query_route_duration_ms{leg}` | Histogram | How long the router took to choose, for a query with at least one serving leg that applied, by the leg that answered (`live` included), with `route_total`'s `leg` values. The veto and each leg's compile, not the query's run. Not recorded under simulated materialization. |
| `publisher_query_walks_total{site}` | Counter | Walks a query made of the compiled model for a fact the served copy's compile or the bind records, because the record did not cover the query (an inline `extend`, an unrecorded lane or stored set). `site`: `served_copy_declines`, `scope`, `rollup_candidates`, `path_chain`. Temporary: once a site stays at zero across a deployment, its walk is deleted, and the counter with the last of them. |
| `publisher_materialization_rebind_total{trigger,outcome}` | Counter | Refreshes of a package's serve bindings outside a load, `success` or `failed` (the bindings stay as they were). `trigger`: `store` (the package's loaded copies rebound from the run store, after a run commits, a table is dropped or a run deleted), `lapse` (a bound table's freshness window lapsed), `capability` (a read of how a source compares strings re-derived the plan), `catalog` (the bound tables read again after a stored read failed), `retry` (a retry of the tables a bind left unread). |
| `publisher_materialization_table_read_total{trigger,tier,outcome}` | Counter | Bound tables whose columns a `bind` (or the rebind from the catalog), a standalone `run` holding the tables it would carry, or a `retry` read, one per table per read: `read`, `unread` (the read failed or found nothing) or `timed_out`. An unread table answers live until a read of it succeeds. |
| `publisher_materialization_read_retry_total{tier,outcome}` | Counter | Retries of the tables a bind left unread, with backoff, up to ten: `scheduled` each time one is armed, `recovered` when one leaves nothing unread, `exhausted` when the last still left some, beside a WARN `Gave up reading bound tables again; …` naming the package. Alert on `exhausted`. |
| `publisher_materialization_plan_omitted_total{reason}` | Counter | Sources or files an adopted build plan left out because planning them failed (`BuildPlan.omittedSources[].reason`: `unkeyable`, `eligibility_check_failed`, `projection_failed`, `rollup_companion_failed`, `rollup_companion_blanking_failed`, `materialize_companion_failed`, `persisted_view_companion_failed`, `address_shared_across_connections`, `upstream_address_shared_across_connections`, `upstream_check_incomplete`, else `other`), once per entry per adopted plan. |
| `publisher_materialization_plan_findings_total{code}` | Counter | What a build plan's derivation found and could not say in the plan, once per finding per derivation, beside the log line that names the package. `code`: `connection_digest_skipped`, `connection_unresolved`, `persist_gate_unclassified`, `persist_annotation_unparseable`, `persist_companion_omitted`, `persist_annotations_unread`, `persist_projection_failed`, `incremental_declaration_unread`, `refused_source_unaddressable`, `eligible_source_unaddressable`, `cross_file_chain_failed`, `chained_copy_omits_declarations`, `extension_not_over_parent`, `generated_build_failed`, `cross_file_parent_unplanned`, `cross_file_parent_not_rerooted`, `cross_file_columns_differ`, `companion_failed`, `persist_columns_underived`, `rollup_base_copy_failed`, `rollups_from_warehouse`, `parent_key_check_uncompiled`, `grain_join_unchecked`, `grain_join_check_uncompiled`, `rollup_key_check_uncompiled`, `upstream_unread` (a source refused because a table it reads could not be read from its catalog), `upstream_check_incomplete` (a source left out unrefused because this server had no free database session to read a table it reads from its catalog), `joined_side_not_rerooted` (a build did not compile over the tables of the stored sources it joins, so it reads them from their origins). `generated_build_failed` and `companion_failed` are Publisher defects. |
| `publisher_materialization_serve_verdicts_duration_ms{outcome}` | Histogram | Computing a package's serve verdicts (a package read, a status poll, a preview): `computed` or `failed`. |
| `publisher_served_copy_compile_duration_ms{leg,where,outcome}` | Histogram | Compiling one pass of a model's served copy (`leg` `served`) or one variant of a persisted view, persisted query or rollup (`view`, `query`, `rollup`): `where` `worker` (a package-load worker, off the event loop) or `inline` (this thread), `outcome` `compiled` or `failed`. |
| `publisher_materialization_pin_excluded_total{reason}` | Counter | Built tables a query looked up and its pin left out, once per table per query, so the query answered live. `reason`: `expired` (past its freshness bound; before 0.25.0 this was `stale`, past its window). |
| `publisher_materialization_simulation_reads_total{outcome}` | Counter | Warehouse reads a simulated materialization made to predict its tables: `read`, `failed`, `timed_out`, or `budget_spent` (it never started, the simulation's read budget spent). Recorded once the simulation's unmetered scope has ended: the simulated build and bind themselves record no metric. |
| `publisher_extract_column_type_mismatch_total{stage,declared}` | Counter | Stored columns whose type does not serve as Malloy declares it: `stage` `build` with `declared` `cast_failed`, when an extract's build's cast to the declared type failed, failing the build. |
| `publisher_extract_build_attribution_skipped_total{reason}` | Counter | Extract builds whose warehouse read ran unattributed while tagging was on: the read and the build succeeded, but the label in the warehouse's query history and the cost were lost. `reason`: `job_listing_unavailable`, `tag_failed`, `read_row_not_found`, `read_row_ambiguous`, `cost_query_failed`. |
| `publisher_extract_refusals_total{reason}` | Counter | Queries an extract would answer, refused at serve time. `reason`: `awaiting_build`, `expired` (past its freshness bound; 0.25.x did not count it), `refused` (the extract's state, each a 409 `SOURCE_REFUSED`), `refinement`, `timezone` (what the query asked of the copy, a 400), or `catalog_unreadable` (the extract destination's catalog could not be read, a 503 `EXTRACT_CATALOG_UNREADABLE`). |
| `publisher_source_refused_total{queryClass}` | Counter | Queries answered `409 SOURCE_REFUSED` on the model's own path: they read a source of a published version whose input fails its binding check ([inputs](inputs.md#5-serving-and-refusal)), or a stored table whose `freshness.fallback` is `refuse` and that is expired, never built or withdrawn (`load-table-expired`, `load-table-unbuilt`, `load-table-withdrawn`). An extract's reader refused for its extract is not counted. `queryClass`: the query's class as its caller set it, `unknown` when none. |
| `publisher_input_refused_handles` | Gauge | Inputs of the loaded published versions bound to the refusal provider: their sources answer `SOURCE_REFUSED`. Alert above 0. |
| `publisher_input_check_duration_seconds{trigger}` | Histogram | How long a re-check of a version's inputs took (`trigger`: `recheck`). |
| `publisher_input_check_incomplete_total` | Counter | Inputs a binding check could not fully read by its deadline, or whose read failed without saying the table is gone or not permitted (`load-check-incomplete`); each kept the verdict it had. |

`table_collision_total` and `build_plan_compute_failed_total` are the ones to alert on: the first is
two sources answering from one table's rows, the second a package whose stored tables all went live.
A rising `incremental_step_total{step="seed"}` means incremental refresh is not engaging.
`read_retry_total{outcome="exhausted"}` (bound tables answering live until the next bind) and
`plan_findings_total{code=~"generated_build_failed|companion_failed"}` (a Publisher defect) are
worth an alert too.

## Report and deprecation metrics

Under the same `publisher` meter. Labels are bounded enumerations; none is a package name or a path.

| Metric                                                  | Type      | What it counts                                                                                                                                                                                                                                                                                                                                                          |
| ------------------------------------------------------- | --------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `publisher_report_discovery_duration_ms{during}`        | Histogram | One pass reading a package's reports and linting them: `load`, `reload`, or the dry run of a package-scope compile (`compile`).                                                                                                                                                                                                                                         |
| `publisher_reports_discovered_total{layout}`            | Counter   | Reports served after a load or reload, by `grid` / `linear`, once per pass.                                                                                                                                                                                                                                                                                             |
| `publisher_report_files_total{status}`                  | Counter   | Files carrying an artifact tag at a load or reload: `served`, `tileless` (a grid report with no tiles yet), `invalid` (a tag that makes no report), `dropped` (a report that could not be read).                                                                                                                                                                        |
| `publisher_report_lint_findings_total{code,severity}`   | Counter   | Report lint findings at a load or reload, once per pass. `code` is the finding's own code (docs/reports.md, "Report findings").                                                                                                                                                                                                                                         |
| `publisher_report_read_duration_ms{route,status_class}` | Histogram | `GET …/reports` (`list`) and `GET …/reports/{path}` (`get`), by `2xx` / `4xx` / `5xx`.                                                                                                                                                                                                                                                                                  |
| `publisher_report_writes_total{outcome,layout,reason}`  | Counter   | Report saves. `outcome`: `created`, `replaced`, `conflict`, `compile_failed`, `refused`, `rolled_back`, `rollback_failed`. `reason` says why one did not land (`none` when it did; `versioned` for a package whose files a write cannot change in place).                                                                                                               |
| `publisher_report_write_duration_ms{outcome,layout}`    | Histogram | A save end to end, compile and package reload included.                                                                                                                                                                                                                                                                                                                 |
| `publisher_deprecated_usage_total{feature}`             | Counter   | Uses of a deprecated feature, labelled by the `feature` each entry of [deprecations.md](deprecations.md) names: a request to a legacy route or carrying a legacy field, a package load that uses a deprecated form, and once per startup each deprecated setting name in use, as `config:<old name>` with the name as spelled (`config:MCP_PORT`, `config:--mcp_port`). |

`rollback_failed` is the one to alert on: a save compiled, landed, would not reload, and the previous
text could not be put back, so the package may be serving either. `publisher_deprecated_usage_total`
reaching zero for a feature across a release is the signal that it can be removed.

## Package load metrics

Under the same `publisher` meter, in milliseconds, with buckets up to 5 minutes. None is labelled by
path; only `malloy_package_load_duration` carries the package name.

| Metric                                                                                                                 | Type       | What it measures                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| ---------------------------------------------------------------------------------------------------------------------- | ---------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `malloy_package_load_duration{malloy.package,status}`                                                                  | Histogram  | A load up to the point its models are hydrated and validated. Recorded before report discovery and the persist build plan run, so it reads below the time a caller waits for a load; unchanged for continuity.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| `malloy_package_load_compile_duration{status}`, `_schema_fetch_duration{status}`, `malloy_package_load_schema_fetches` | Histograms | Inside the package-load worker: compile time, including the render-tag results, companions and build plan it prepares for the main thread; time waiting on proxied schema fetches; and how many fetches there were.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| `publisher_package_load_phase_duration_ms{phase}`                                                                      | Histogram  | Each stage of a load that succeeded, one sample per stage per load: `worker` (the worker's job as the main thread waits for it), `hydrate` (building the served models from its output and checking their persist names), `render_validation`, `discovery` and `lint` (the package's reports), `build_plan` (applying the plan the worker derived, or deriving it here when the worker left it at its soft deadline; absent when it failed), `entities`, `index_upstreams` (the build plan's `indexes`: recording each `#(index)` fingerprint's build IDs, wherever the entities were planned, and mapping them onto the plan) and `total` (the whole load). Every stage but `worker` runs on the main thread. Recorded by package loads only; a reload (a manifest rebind or a materialization refresh) records none. |
| `publisher_index_upstreams_unknown_total{reason}`                                                                      | Counter    | `#(index)` dimensions a load lists in its build plan's `indexes` with `readsSourceEntityIds: null` (re-embed after every run), one per dimension: `composite`, `unmatched` (an upstream whose build is refused or reads a given), `build_id`, `digest_missing`, `not_planned`, `unresolved_root`, `unresolved_source`, `depth_limit` or `threw`. See [Re-embedding dimensional indexes](materialization.md#re-embedding-dimensional-indexes-after-a-run).                                                                                                                                                                                                                                                                                                                                                              |

`total` minus `malloy_package_load_duration` is the part of a load after its models are validated
(discovery, lint and the build plan), which the older metric does not see. Every stage is wall-clock
time. The main-thread stages yield to other requests every 10 ms, so they include the time spent
serving them: a stage grows with traffic as well as with package size, and is read alongside the
server's request rate. None of them measures main-thread CPU.

## Server settings (top level of `publisher.config.json`)

Settings that describe the server itself, rather than an environment, sit at the top level of the
config, beside `environments`:

| Field              | Default      | Meaning                                                                                                                                                                                     |
| ------------------ | ------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `frozenConfig`     | `false`      | `true` makes the server read-only through the API: every write to environments, packages, connections, the theme and saved reports answers `403`. Reported on `GET /status`.                |
| `role`             | `serve`      | What the process is: `serve`, `build` or `admin`, described [below](#process-roles).                                                                                                        |
| `adminApiEnabled`  | `true`       | Whether the admin API may run; it still starts only when `PUBLISHER_ADMIN_PORT` is set. `false` refuses to start if `PUBLISHER_ADMIN_PORT` or `PUBLISHER_ADMIN_CATALOG_DATABASE` is set.    |
| `versionPromotion` | `on-publish` | What publishing a [package version](package-versions.md) does to the package's `latest`: `on-publish` or `explicit`. `PUBLISHER_VERSION_PROMOTION` wins over it. Reported on `GET /status`. |
| `theme`            | _none_       | The server's default theme ([theming.md](theming.md)).                                                                                                                                      |
| `mcp`              | _none_       | MCP settings ([below](#mcp-settings-mcp)).                                                                                                                                                  |
| `retrieval`        | _none_       | Retrieval settings for `get_context` ([above](#providers-and-the-retrieval-settings)).                                                                                                      |
| `environments`     | `[]`         | The environments to serve.                                                                                                                                                                  |

`role` and `adminApiEnabled` can also be given as `PUBLISHER_ROLE` and `PUBLISHER_ADMIN_API_ENABLED`, or as
`--role <role>` and `--[no-]admin-api-enabled`; a flag wins over the variable, and the variable over the
file. In the file `adminApiEnabled` is `true` or `false`, or a `${VAR}` reference; a variable takes
`true/false`, `1/0`, `yes/no` or `on/off`. Any other value fails startup, and so does `role: admin` with
`adminApiEnabled` false. A server that serves other people's environments sets `"adminApiEnabled": false`,
and the process holding the admin API's catalog credential sets `"role": "admin"`
([ducklake.md](ducklake.md), "Running it on its own").

### Process roles

`role` says what one Publisher process is:

| Role    | Runs                                                                                                                                                      |
| ------- | --------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `serve` | The main API, MCP and the Console, and the environments they serve. The default.                                                                          |
| `build` | The main API's host-driven routes only, for a process that builds and serves no query. No MCP, no Console.                                                |
| `admin` | Only the admin API: it requires `PUBLISHER_ADMIN_PORT`, loads no environments (so watch mode is absent), and refuses to start if the config declares any. |

A `build` process answers the routes a host drives and nothing else. This is the whole list, and the one place
it is kept (`BUILD_ROUTES` in `routes/role_guard.ts` is the code behind it):

| Method        | Path                                                                    | For                                                                                                                               |
| ------------- | ----------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------- |
| `GET`         | `/health`, `/health/liveness`, `/health/readiness`, `/metrics`          | probes and the scrape                                                                                                             |
| `GET`         | `/api/v0/status`                                                        | the server status (not the package status, which a build process refuses)                                                         |
| `POST`        | `/api/v0/environments`                                                  | create an environment                                                                                                             |
| `PATCH`       | `/api/v0/environments/{env}`                                            | re-push a storage destination the first push missed                                                                               |
| `POST`        | `/api/v0/environments/{env}/packages`                                   | install a package                                                                                                                 |
| `GET`         | `/api/v0/environments/{env}/packages/{pkg}/build-plan`                  | read the build plan a host creates a build from                                                                                   |
| `PUT`         | `/api/v0/environments/{env}/packages/{pkg}/versions/{version}/manifest` | bind a manifest from a `{ "manifestLocation": … }` body; the legacy `PATCH …/packages/{pkg}___{version}` is rewritten to it first |
| `POST`        | `…/packages/{pkg}/materializations`                                     | create a materialization                                                                                                          |
| `GET`, `POST` | `…/packages/{pkg}/materializations/{id}`                                | read one, and cancel it (`?action=cancel`)                                                                                        |

Every other route of the main API, a query included and every legacy `/projects/*` route with it, answers
`403` with `reason: ROLE_NOT_SERVING`, and a route added later is refused until it is listed. A build process serves
no query, but it does not narrow what a caller who reaches it may start: see
[security-posture.md](security-posture.md#operating-model-a-microservice-behind-your-gateway).

`servingApiEnabled` is deprecated. `servingApiEnabled: false`, as a config key, `PUBLISHER_SERVING_API_ENABLED` or
`--no-serving-api-enabled`, is read as `role: admin` when it is the name that wins, with a warning that names
`role`: where several names of it are set, a flag wins over a variable and a variable over the file, and the others
warn that they are ignored. A `true` in any form only warns, since it is the default (`role: serve`). Given beside a `role` it disagrees with (`false` with `serve` or
`build`, or `true` with `admin`), it fails startup, naming both; given beside one it agrees with, it only warns.
Keep `servingApiEnabled: false` (or `PUBLISHER_SERVING_API_ENABLED=false`) beside `role: admin` until no rollback target predates 0.26.3, or roll an admin process back only to an image that reads `role`: an older image ignores `role` and defaults `servingApiEnabled` to true, so it would start the main API and MCP beside the admin listener while holding the catalog credential. Set together, the two start as admin with one deprecation warning.

A build process refuses `PUBLISHER_ADMIN_CATALOG_DATABASE` whatever the admin port or `adminApiEnabled`, since it never holds the
admin API's catalog credential, and warns at startup when `PUBLISHER_MCP_PORT` is set, since it binds no MCP server. A live boolean
switch also reads `--switch=true` and `--switch=false`, as `--serving-api-enabled=false` reads; any other value after the `=`
refuses startup, naming the flag.

## MCP settings (`mcp`)

The `mcp` block of `publisher.config.json` holds settings for the MCP server: `port`, `host`,
`corsOrigins`, `configFileEnabled`, `includeHiddenFilesAndSources`, `appOrigin` and `trace`, each
the `mcp.*` setting of that name in [the table above](#environment-variables--cli-flags), where a
variable or a flag can also set it. The one with more to say is `includeHiddenFilesAndSources`:

```json
{ "mcp": { "includeHiddenFilesAndSources": true } }
```

- `includeHiddenFilesAndSources` (boolean, default `false`): offer the `includeHiddenFilesAndSources`
  parameter on MCP `execute_query`. With it, a query can run the files and sources a package's
  `index.malloy` hides, so an author can test them before publishing them. It never bypasses
  `#(authorize)` or `#(access_filter)`. Leave it off on a server that answers questions: off removes
  the parameter from the tool's schema, so an agent is never offered it. The REST parameter of the
  same name does not depend on this setting.
- The value is read once, at startup. Restart the server after changing it.
- Write `true` or `false`. Any other value fails startup, a string included: `"yes"`, which another
  boolean setting reads as on, was read as off here.
- An `mcp` that is not an object fails startup.

## Theming

Publisher renders charts, tables, and dashboard tiles with a configurable light/dark theme. See
[theming.md](theming.md) for the config-file, editor, and per-chart annotation layers.

## Startup signals

The server prints one line to stderr when it is ready, so a script can wait for it instead of polling
`/api/v0/status`:

```
PUBLISHER_READY url=http://localhost:4000 mcp=http://localhost:4040 environments=1 packages=3 load_errors=0
```

- `load_errors` counts configured packages and environments that failed to load. When it is not 0,
  `/api/v0/status` names each one under `.loadErrors`.
- `url=` reads `localhost` when the server binds every interface (the default); a configured `--host`
  shows as itself.
- `mcp=` is left out on a `role: build` process, which binds no MCP server.
- If initialization fails, `PUBLISHER_INIT_FAILED` is printed in its place. A startup failure outside
  initialization — a port already in use, say — crashes without either token.
- A failed initialization either exits or stays up. **It exits non-zero** for the failures listed
  below: a setting or config file that cannot be read, a `publisher.db` that lost rows, and simulated
  materialization that cannot start watching (and a Node below the floor exits with its own line,
  below). **It stays up, not
  ready** for every other one: readiness answers `503`, liveness `200`, and `/api/v0/status` carries
  `initError`. That covers a `publisher.db` the migration runner refuses or DuckDB cannot read
  (`PUBLISHER_STORE_*`, under `store.onUnusable=refuse`), an invalid `retrieval` block, and any other
  error while loading the environments. A supervisor that restarts on exit should alert on
  `PUBLISHER_INIT_FAILED` either way.
- A setting whose value does not parse, or a `publisher.config.json` that cannot be read or parsed,
  also prints `PUBLISHER_INIT_FAILED` (after one line per bad setting) and exits non-zero before
  binding anything.
- A `publisher.db` that lost rows its package folders under `publisher_data/` still name (its `.wal`
  missing or torn, as a copy or restore that took `publisher.db` alone after a crash leaves it) prints
  `PUBLISHER_INIT_FAILED` naming the folders and the fix, logs `store_rows_missing` at error level, and
  exits with code 1 without serving, keeping every package folder: it refuses before the crash cleanup
  that removes a folder with no row, and before anything an interrupted write left aside is settled.
  A leftover the boot cannot prove uncommitted is refused the same way, logging `recovery_unsettled`
  with each path and its recovery step. See
  [local-state.md](local-state.md#the-recovery-contract) for how to recover.
- On a Node older than 24 the server prints `PUBLISHER_UNSUPPORTED_NODE required=>=24 detected=<version>`
  and exits non-zero before binding anything, so a script waiting on `PUBLISHER_READY` fails fast
  instead of hanging. Every `@malloydata/*` dependency shares that floor; older runtimes are untested
  and have failed in ways that never mention Node. The check applies to Node only: under Bun (the
  Docker image, `bun run`) it does not run.
- In [check mode](#check-mode-for-ci) neither `PUBLISHER_READY` nor a listener appears: the run ends
  with `PUBLISHER_CHECK_OK` or `PUBLISHER_CHECK_FAILED` instead.

### Readiness probes

Every listener (REST, MCP, and admin when it is on) answers three Kubernetes-style probes:

| Probe                               | Answers                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| ----------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `GET /health/liveness`              | `200 {"status":"UP"}` while the process is up, `503 {"status":"DOWN","reason":"STORE_UNRECOVERABLE"}` once Publisher's own database (`publisher.db`) cannot be recovered: it failed to reopen twice, or to close its invalidated instance or a replacement that did not open. A DuckDB connection that cannot be recovered does not fail it; that costs the connection only. `GET /health` keeps answering `200`, reporting `livenessState` as `DOWN` exactly when this probe fails.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| `GET /health/liveness?strict=true`  | As above, and also `503 {"status":"DOWN","reason":"CONNECTION_UNRECOVERABLE"}` once a DuckDB connection is down until a restart: a file-backed `duckdb` instance that had to be abandoned (a handle failed to disconnect, or its close failed), a dead file instance still draining after two full lookup waits, or an in-memory `ducklake` or MotherDuck connection whose instance died past the cap of 4 abandoned instances in the process (held down, not replaced). It reads the list `GET /api/v0/status` reports under `unrecoverable`, so it fails exactly while that list is non-empty; a scope no live environment or package owns is in neither. Use it where a restart is the right price for bringing one connection back: a server that serves one deployment ([which probe](deployment.md#which-liveness-probe)). Until then, a query on a down connection answers `503` with `reason: CONNECTION_UNRECOVERABLE` and no `Retry-After`. A fatal DuckDB error the process recovers from fails neither form, and neither does a connection whose own setup crashes DuckDB (`424` `CONNECTION_SETUP_CRASHED`, which a restart would usually rerun). Nor does a `duckdb` connection refused because its file still holds a deleted connection's database that could not be moved aside: it answers `503` `CONNECTION_UNRECOVERABLE`, but is not listed under `unrecoverable`; remove the file and its `.wal`, or restart, which moves it. |
| `GET /health/readiness`             | `200 {"status":"UP"}` once initialization finished and until SIGTERM, `503 {"status":"DOWN"}` otherwise. A package that failed to load does not fail it, so one broken package never takes a pod's healthy packages out of rotation. While the memory governor is [stuck on native memory](deployment.md#a-memory-governor-stuck-on-native-memory) it answers `503 {"status":"DOWN","reason":"MEMORY_STUCK",...}`, and `GET /health` reports `readinessState` as `DOWN`; liveness stays `200`. With `store.postgresUrl` set, while that Postgres database cannot be reached it answers `503 {"status":"DOWN","reason":"POSTGRES_STORE_UNREACHABLE",...}` and passes again once it answers; liveness stays `200`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| `GET /health/readiness?strict=true` | As above, and also `503` while any configured environment or package failed to load, or a package serves a stale model after a reload that did not compile. The body names each one and nothing more: `{"status":"DOWN","loadErrors":[{"environment":"prod","package":"sales","stale":false}],"details":"GET /api/v0/status names the cause of each under loadErrors."}`. With `auth.bearerTokens` set, only a request with a valid token gets the names; any other gets the `503` with `redacted: true` instead of the list.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |

`strict` takes `true` or `false` only, on liveness and readiness alike; any other value answers `400`,
as every boolean query parameter does. Use the strict form where a failed package should hold a rollout or fail a smoke test
(a deploy gate, a CI job that boots the server); keep the plain form for the probe that routes
traffic. On the standalone admin server, which loads no packages, the two are the same.

The body carries names, not causes: a load error can quote model source or a database driver's text,
and `/health/*` is often reachable where the API is not, so read the cause from `/api/v0/status`.

Strict readiness reads load errors only, which is narrower than [check mode](#check-mode-for-ci): a
package that loaded but carries a `warnings` entry with severity `error` (a report that does not
resolve, say) fails `--check` and still answers `200` here.

## Check mode for CI

`--check` (or `PUBLISHER_CHECK=true`) loads and compiles every package the config names, prints what
is wrong, and exits. It reads the config as written: the `--config` file, or `publisher.config.json` in
the server root (`--root`). It never falls back to the bundled samples and never reads stored state:
it loads into a fresh temporary server root of its own and deletes it on the way out, so it writes
nothing to the real root, binds no port, prints no `PUBLISHER_READY`, writes no `.mcp.json`, and can run
beside a server serving the same root.

```bash
npx @malloy-publisher/server@latest --check --config ./publisher.config.json
# from a clone, after `bun run build`
bun run start --check
```

It prints the problems to stdout, one line each and nothing else (the log goes to stderr), then one
summary line to stderr:

```
models/sales/orders.malloy:3:1: error: unexpected '}' (syntax-error) [prod/sales]
models/sales/customers.malloy:12:20: error: 'region_nme' is not defined (field-not-found) [prod/sales]
models/marketing/funnel.malloy: warning: events -> by_week: Unknown render tag 'subtitle' on field 'root' [prod/marketing]
PUBLISHER_CHECK_FAILED environments=1 packages=1 load_errors=1 errors=2 warnings=1
```

- **A problem line** is `<file>:<line>:<col>: <severity>: <message> [<environment>/<package>]`. The
  file is relative to the working directory when it is inside it, and absolute otherwise, written
  with the platform's separator, so Windows prints `models\sales\orders.malloy`. Line and
  column are one-based. A Malloy diagnostic code, when there is one, follows the message in
  parentheses.
- **On GitHub Actions** (`GITHUB_ACTIONS=true`, which the runner sets), each line is followed by its
  workflow command, `::error file=…,line=…,col=…::<message>` (or `::warning`), so the annotation
  lands on the file in the pull request; a setting that does not parse is a bare `::error::`. The
  workflow command always writes the file with `/` separators, on Windows too. GitHub
  hides those lines from the log. The file must be
  relative to the checkout for the annotation to attach, so run the check from the repository root.
- **Every model's errors, not only the first.** A package that fails to load stops at its first model
  that does not compile. When the package's `location` is a local directory, check mode compiles every
  model there and reports each error at its position. A package fetched from git, GCS or S3, or one
  that failed for a reason other than a compile error (an unusable `publisher.json`, an invalid
  `#(materialize)`), is reported by its load error, on one line led by `<environment>/<package>:`.
- **Warnings** are the `warnings` of each package that loaded (render tags the renderer cannot apply, a
  refused `#(materialize)`, a report that does not resolve, and the rest the `Package` schema lists). One
  with severity `error` fails the check; one with severity `warn` is printed as `warning:` and fails it
  only with `--check-fail-on-warnings` (`PUBLISHER_CHECK_FAIL_ON_WARNINGS=true`). They carry a model,
  not a position.
- **A note per materialized item.** Each `#(materialize)` source, persisted view or
  named query, and `#(rollup)` of a package that loaded gets one `note:` line, the
  [materialization summary](materialization.md#the-materialization-summary) row for it:
  `<model>: note: <kind> <name> (<tier> on <destination>): <state>; <serving>[, reason <code>]
(materialization-summary) [<environment>/<package>]`, for example
  `models/sales/orders.malloy: note: materialize daily (database on warehouse): awaiting build; served from its table once built (materialization-summary) [prod/sales]`.
  A note never fails the check and is not counted: an item that is valid but will not be built is also a
  package warning (`materialize-not-built` and its siblings), which `--check-fail-on-warnings` fails
  on. On GitHub Actions a note's workflow command is `::notice`, for the first nine notes of a run;
  past that, one `::notice` says how many more are in the log, the tenth, since GitHub shows at most
  ten notices per step. Nothing is built in check mode, so an
  item reads `awaiting build`, `not buildable` or `refused`, never `built` or `failed`.
- **The summary line** is `PUBLISHER_CHECK_OK` or `PUBLISHER_CHECK_FAILED`, then `environments` and
  `packages` (what loaded), `load_errors` (what did not, as `PUBLISHER_READY` counts them), `errors`
  and `warnings` (problem lines by severity). When it could not check, it is
  `PUBLISHER_CHECK_ERROR error="<why>"` instead, and the reason is also the one stdout line.
- **The exit code** is `0` when it checked and found nothing wrong; `1` when it checked and an
  environment or package failed to load, or a problem line is an error; and `2` when it could not check:
  no config (none at the server root, or a `--config` path that does not exist), a config with no
  environments, a config or setting that does not parse (which also prints `PUBLISHER_INIT_FAILED`), or
  storage or a temporary directory that could not be created. A stale model cannot occur, since nothing
  has reloaded; the strict readiness probe above covers that on a running server.
- **It starts from an empty server root**, as a fresh CI environment does. A model that reads tables
  loaded or persisted earlier into a DuckDB or DuckLake file under the server root (an environment's
  `publisher_data/`) fails `--check` even though the running server serves it; point such a connection
  at a file outside the server root, or build the tables as part of the check's setup.
- **Interrupted**, by SIGHUP, SIGINT or SIGTERM, it removes its temporary root, prints
  `PUBLISHER_CHECK_ERROR error="Interrupted by <signal>."` and exits `128 +` the signal's number (`143`
  for SIGTERM); a crash removes it and exits `2`. A root left behind by a check that was killed
  outright (`publisher-check-<pid>-…` in the system temporary directory) is removed by the next check.
  That sweep reads process ids, so checks in separate PID namespaces sharing one temporary directory
  (containers with a host-mounted `/tmp`) can remove each other's live roots: give each container its
  own `TMPDIR`.

[deployment.md](deployment.md#checking-packages-in-ci) has a GitHub Actions workflow that runs it on
every pull request.
