<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Security posture

What Publisher does and does not defend against, stated once so individual features can be
judged against it instead of each inventing their own answer.

This is a statement of the current posture plus the known gaps in it. It is not a claim that
Publisher is hardened; several things below are open, and they are listed rather than glossed.

For how to report something, and for the line between "working as documented" and a vulnerability,
see [SECURITY.md](../SECURITY.md). That policy decides what gets triaged as a report; this document
explains the posture it decides against. Where the two touch, the policy is the authority on
reportability: the unauthenticated API and the permissive default framing policy are both
classified there as working as documented, so the gaps below are arguments for changing the design,
not vulnerability reports.

## Operating model: a microservice behind your gateway

Publisher is a microservice, not an internet-facing product. It has no user accounts and does not
authenticate anyone. It is meant to run in one of two ways:

- **Locally, with your own permissions.** On a laptop or workstation, bound to loopback
  (`--host 127.0.0.1`). Its connections use whatever credentials you configure, usually your own, so
  it reads what those credentials can read. A connection in `publisher.config.json` that carries
  someone else's credentials reads with theirs.
- **Inside your existing cloud, behind your gateway.** A service in your own network, reached only
  through an authenticating gateway or the application that embeds it. Its connections use a
  service identity you grant, scoped by your cloud's own IAM.

Every access control Publisher has is evaluated against what the request carries:
`#(authorize)`, `#(access_filter)`, `#(secure)` givens, the discovery and query boundaries,
`#(carries)`, and the access record. These controls enforce your policy only when a tier you trust
stands in front of Publisher and does all of the following:

1. Authenticates the end user.
2. Sets the givens from that verified identity, replacing any value a client sent. At minimum this
   covers every given a package declares `#(secure)`.
3. Is the only network path to Publisher's ports. REST (`:4000`) and MCP (`:4040`) are not exposed to
   untrusted callers.
4. Blocks the routes a gated package's callers must not use:
   - raw SQL against a connection: `sqlQuery`, `sqlSource` and `sqlTemporaryTable`
     (`…/connections/{connectionName}/sqlQuery` and its siblings, environment- and package-scoped,
     on every prefix). Each runs the caller's SQL with the connection's own credentials, and no
     model gate applies. On a connection whose driver accepts more than one statement, or anything
     but a SELECT, that SQL can modify data or the schema as far as those credentials allow; only a
     DuckDB-backed connection and a managed database hold it to a single SELECT (below). Restrict
     these routes to callers you would give the connection's credentials. They are the one
     exception to the rule that every query reaching SQL goes through policy first
     ([policy over data](materialization-architecture.md#policy-over-data-rule-k-1)): they
     compile no model, so there is no gate for policy to apply. These routes, and the
     table and listing routes below, read whatever the connection reaches: for a managed DuckLake
     connection, its `main` schema, the schemas its `readableSchemas` lists, and the schema each
     storage destination over its catalog writes into (`destinationSchema`), read-only. Publisher's
     own stored tables and extracts are no exception: Publisher hides none of its own tables from
     them, at environment or package scope, and time travel (`AT (VERSION => n)`) is allowed.
     Restricting who may call them is the gateway's job;
   - a connection's table stats route (`…/connections/{connectionName}/schemas/{schemaName}/tables/{tablePath}/stats`,
     on every prefix, from the release that adds it). It returns no row value, but it describes
     the size of any table the connection can read, the model's gates aside. On DuckDB and
     MotherDuck the row count is counted from the table, so that answer writes an access record
     with `decision: "ungated"`, as raw SQL's does. On DuckLake it is read from the catalog's
     metadata and writes none. The table read's `include=collations` adds only the
     columns' types and collations, and is allowed or blocked with the table read itself;
   - the MCP `search_database_schema` tool given a `tableName`, which returns the same stats for
     that table (BigQuery's exact row counts and bytes, DuckLake's from its catalog, exact unless a
     `rowCountBand` marks an estimate, Postgres and Snowflake catalog figures, DuckDB's row-group
     estimate for a DuckDB or MotherDuck table; never a counted one), the model's gates aside, as
     the stats route does;
   - `/compile` at `file` or `package` scope, and the MCP `compile_model` tool at the same scopes;
   - the `x-publisher-bypass-authorize` header;
   - the `includeHiddenFilesAndSources` query parameter on the model, query and entities routes,
     which lifts a package's curation for one request: strip it, or allow it only for trusted
     callers (the Console's editor sends it). The gates on the source a query enters through still
     apply;
   - the operator write routes: creating, updating or deleting an environment or package, writing a
     model (`PUT …/models/{path}`), and managing connections. A caller who can write a package can
     publish an ungated source over the same connection. Block them at the gateway, or set
     `"frozenConfig": true` so the server refuses them.
   - the materialization routes (`…/packages/{packageName}/materializations` and everything under
     them). A run's record carries its build manifest, and each entry names the physical table a
     source was built into. A database entry also lists `nativeSchema`: every column of the table,
     including ones the model marks private or internal, with its warehouse type. No row value is
     returned, but the names and types describe your warehouse, so restrict these routes to
     operators.
   - the reads of what a version takes from the warehouse:
     `GET …/packages/{packageName}/versions/{versionId}/contract`, the version's input contract, and
     `GET …/packages/{packageName}/versions/{versionId}/inputs`, its inputs and the result of their
     last check. A host uses them to keep a version's contract and to follow its checks, and an
     operator to see why a source is refused. Neither returns a row value. They describe your
     warehouse, so admit the host and operators, and withhold them from other callers.
     `api-doc.yaml` marks both `x-audience: host`.
   - the binding-record push (`PUT …/packages/{packageName}/versions/{versionId}/inputs`, from
     0.25.0). It refuses a version's sources, or serves a refused one again, with no reload, so
     it is a governance write: admit it on the host's path only, never from a client
     ([who may rebind](inputs.md#who-may-rebind)). Publisher cannot tell a host's call from a
     client's; it checks only that the record's generation is newer than the one applied. The
     same record rides a publish and a manifest bind as `bindingRecord`: admit that field on the
     host's path only, too.
   - the materialized-table drop
     (`DELETE …/packages/{packageName}/connections/{connectionName}/materializedTables/{tableName}`,
     from 0.16.0). It drops a table in the warehouse, so allow it only to the operator that owns
     the package's materialization lifecycle. Publisher relies on the gateway for who may call it,
     and enforces ownership itself: whoever the gateway admits can drop only a database-tier table
     that a run record of the package names on that connection, or whose ownership mark names the
     package and the very place the warehouse's catalog says the requested name resolves to now
     (a mark copied onto another table by a rename, a move to another schema, a clone, or a copy
     a search path finds first proves nothing, and a mark from before 0.16.0 is not accepted). The
     mark proves ownership only if everyone who can edit a table's comment or description in the
     warehouse could also drop that table: on BigQuery `bigquery.tables.update` changes a
     description without `bigquery.tables.delete`, and on Databricks `MODIFY` allows
     `COMMENT ON` but not `DROP`. Grant comment and description edits accordingly. It never
     drops one that a committed run of the package, a loaded package's binding or an active run
     still uses, or that another package marked
     ([the drop route](materialization.md#the-drop-route)). An extract's generation and head
     tables carry the same mark, so the admin API's table writes refuse them too
     (`409 TABLE_OWNED_ELSEWHERE`). Two limits remain. The in-use check
     sees only this server's records and loaded packages: not a package that did not load, bound through a
     host manifest or `manifestLocation`, a reader outside Malloy, another environment or server
     on the same schema, or a re-pointed connection. And the answer tells a caller whether a
     relation the connection can see exists (404 `TABLE_NOT_FOUND` against a 409), for any name
     it asks about; it never names another table's owner. Both are acceptable only because the
     gateway admits the operator alone.
   - the input check (`POST …/packages/{packageName}/versions/{versionId}/checks`) and the package
     read with `?reload=true`. From 0.30.0 each reads the schema of every table the version reads
     from the warehouse and answers after it, so allow them only to operators.
5. Forwards who is asking in the caller header (`x-publisher-caller`, renamed with
   `PUBLISHER_CALLER_HEADER`) and a `traceparent`, so
   the [access record](access-record.md) names the caller.

**Headers a gateway must strip.** `x-publisher-bypass-authorize` is the one request header that
changes what Publisher enforces: carrying the value of `PUBLISHER_AUTHORIZE_BYPASS_SECRET` (or, during a
rotation, of `PUBLISHER_AUTHORIZE_BYPASS_SECRET_PREVIOUS`), it skips
`#(authorize)` and `#(access_filter)` on a query. A compile check, and every MCP tool, ignores it.
Remove it from every inbound
request at the gateway, so only an internal service behind the gateway (an indexer) can set it. The
`/api/v1` spec states the same rule in its overview rather than as a parameter or a security scheme,
so no generated client offers it.

`includeHiddenFilesAndSources` is not a header but belongs beside it: it decides what a request may
reach, past the package's curation. Strip it at the gateway, or allow it only for trusted callers.

Without that tier the controls are advisory. Anyone who can reach the port can set their own givens
and pass any gate. [Bearer-token authentication](#bearer-token-authentication) narrows "anyone who
can reach the port" to callers holding a token, but a caller with the token is still trusted to set
givens, so the gateway's job is the same. The rest of this page is the detail behind that rule.

**A `role: build` process limits what is read back, not what runs.** It answers only the
[host-driven routes](configuration.md#process-roles), refuses every other with `403 ROLE_NOT_SERVING`, and
mounts no MCP and no Console, so it returns no query result. A caller that reaches it can still create
environments and connections, publish a package and start builds, which execute the package's SQL. Only the host may reach it, and the routes it does answer are as
unauthenticated as any other ([deployment.md](deployment.md#process-roles)).

## Bearer-token authentication

Publisher can ask every caller for a shared bearer token. It is opt-in, off by default, and it
does not replace the gateway above: it authenticates **the caller in front of Publisher** (the
gateway, a control plane, an agent's MCP client), not end users, and it sets no givens. What it adds
is that a caller who reaches a port by another path, around the gateway, gets only the probes and
the server's operational state from `GET /api/v0/status`.

Set `auth.bearerTokens` (`PUBLISHER_AUTH_BEARER_TOKENS`, or a whole `${VAR}` reference in
`publisher.config.json`; it is a secret, so it has no flag) to **one token**. That is the normal
state. The setting also takes a second token, separated by a comma, for the time one
[rotates](#rotating-the-token); it is not a way to give each caller its own. A token is at least 16
characters of letters, digits and `-._~+/`, optionally ending in `=`; generate one with, for example,
`openssl rand -base64 32 | tr -d '\n'`. Then every request must carry it in either header:

```text
Authorization: Bearer <token>
X-Publisher-Auth: <token>
```

On a server that already has callers, set it on them first: see [Turning it on](#turning-it-on).

A request passes when either header carries a valid token. `X-Publisher-Auth` is for a gateway that
already puts the end user's own credential in `Authorization` (`Bearer <user JWT>`, `ApiKey …`): an
`Authorization` value that is not a listener token refuses nothing while `X-Publisher-Auth` is
valid, and Publisher reads it for nothing else. Neither value is ever logged; both are masked as
secret headers. Otherwise the request is answered `401`, `reason: UNAUTHENTICATED`, with `WWW-Authenticate: Bearer`. The comparison
is constant-time against every configured token, so the time taken says neither how much of a
token matched nor which token did.

| Listener | Needs the token | Exempt |
| --- | --- | --- |
| REST (`:4000`) | every API route (`/api/v0`, the legacy `/projects` routes), `/metrics`, the Console's pages and assets, data apps (`public/`) and `/sdk/publisher.js` | `GET /health`, `/health/liveness`, `/health/readiness`, CORS preflights; `GET /metrics` with `auth.metricsOpen`; `GET /api/v0/status` reduced to its state (below) |
| MCP (`:4040`) | `/mcp` and every package-scoped MCP URL | the same probes, CORS preflights |
| Admin (`PUBLISHER_ADMIN_PORT`) | every admin route and its `/metrics` | the same probes; `GET /metrics` with `auth.metricsOpen` |

A build process (`role: build`) and an admin process (`role: admin`) apply it the same way.
`GET /api/v0/status` stays open, reduced, because an orchestrator and a load balancer poll it. A
request that sends neither header gets only the state, marked so it cannot be read as a server with
no environments:

```json
{ "operationalState": "serving", "redacted": true }
```

A request that sends either header must match: a matching token gets the whole body (environments,
package names, load errors; `includeLoading` and the other parameters as usual), and a token that does
not match gets the `401` every other route gives, never the reduced body. So a control plane whose
token is wrong or stale sees a refusal, not a worker that seems to hold nothing. Any `Authorization`
header counts as sending one, a non-`Bearer` scheme included, so a poller behind a gateway that
forwards the end user's `Authorization` must send `X-Publisher-Auth` too, or have the gateway strip
`Authorization` from its status polls. Point a Prometheus scrape at `/metrics` with the token (its
`authorization` block), or, for a scraper that cannot send a header, set `auth.metricsOpen`
(`PUBLISHER_AUTH_METRICS_OPEN=true`) to leave `/metrics` open; its series carry counts and timings,
with route and environment names as labels.

**The Console and data apps.** A browser cannot add an `Authorization` header to a page load or to
the requests the Console makes, so with a token set they work only through a proxy or gateway that
adds the header on the way in, which is the deployment this section assumes. Their files are not
exempt: a static page is harmless on its own, but the same rule for every path is simpler to reason
about than a list of exceptions.

**MCP clients.** Give the client the header up front: a client that meets the `401` first may try
OAuth discovery, which Publisher does not offer. For Claude Code,
`claude mcp add --transport http malloy <url> --header "Authorization: Bearer $PUBLISHER_TOKEN"`,
or `--header "X-Publisher-Auth: $PUBLISHER_TOKEN"` when `Authorization` is taken.
With a token set the server writes no `.mcp.json`: a file beside code would have to name the
token, or a variable the client expands, and the server writes neither. It says so at startup,
and notes a `.mcp.json` already in the directory, which sends no token unless one was added to it
([how a client passes the header](configuration.md#the-mcpjson-the-server-writes)).

**Publisher-to-Publisher.** A `publisher` connection to a server with a token set puts that token
in the connection's `accessToken`, which it already sends as `Authorization: Bearer`.

### Turning it on

Callers and servers restart at different times, and in a rolling update old and new processes of both
run side by side, so neither side can switch at one instant. Set the callers first:

1. Set the token on every caller while the server has none. The server reads neither header yet, so
   calls pass with or without it.
2. Once every caller sends the token, set the same token on the server and restart it.

Set on the server first, every caller that does not send the token yet is refused with `401`.

A `GET /api/v0/status` poll that sends no credential is not refused. It gets `200` with only
`operationalState` and `redacted: true`, so a poller you missed in step 1 sees no error. Have it check
for `redacted` before it reads an absent environment as missing.

### Rotating the token

This is what the second token is for: while callers move, the server accepts both.

1. Add the new token beside the old one on the server (`<old>,<new>`) and restart it.
2. Once every server process has both, move each caller to the new token.
3. After the last caller has moved, remove the old token from the server and restart it. Remove it sooner,
   and a caller that still sends the old one is refused.

### Details

**Clients that do not send it yet.** The `malloy-pub` CLI and the SDK have no option for the token;
with one set, run them through a proxy that adds the header, or leave the token unset where they
are used.

**What stays open.** The probes answer without a token, and never refuse one: a wrong token is
answered as no token is. `GET /health/readiness?strict=true` names each environment and package that
failed to load or serves a stale model (never the cause) only to a request with a valid token. Any
other gets the same `503` with no names, marked as the reduced status body is:

```json
{
  "status": "DOWN",
  "redacted": true,
  "details": "Something failed to load or serves a stale model. Send a valid token to read which."
}
```

Startup says, at `info`, that token authentication is on, in every process that applies it.

**Headers sent twice.** An `X-Publisher-Auth` sent twice never matches. Of two `Authorization`
headers, Node keeps the first and Publisher checks that one; a gateway that reads the last of two
would disagree, so have it strip any `Authorization` it does not set itself.

**`callerHeader`.** Do not point it at `Authorization` or `X-Publisher-Auth`: whatever header
it names is written into the access record as the caller, which would put the credential in it (the
token, or the end user's own) there. With a token set, startup warns when it names either one, in any
letter case.

**A blank value.** `PUBLISHER_AUTH_BEARER_TOKENS` present but blank (`=${TOKEN}` with `TOKEN`
unset, in a compose file or a manifest) reads as unset, as every blank variable does, so the check
is off; startup warns that it is. So does a blank `auth.bearerTokens` in `publisher.config.json`
(`null`, which the example file holds, says nothing). A `${VAR}` there that is unset fails startup.

**Browsers.** With a token set, a `401` carries the dev Console's CORS headers, so a page sees the
refusal rather than a CORS failure.

Unset, nothing changes: no header is read, and every route answers as before.

## The trust boundary

**Publisher trusts the operator and the packages the operator registers. It does not
authenticate end users.**

Concretely:

- **Operator diagnostics carry what end users should not see.** An extract finding's `detail`
  (on `/status`, on a publish or reload refusal, in `loadErrors`) may hold the SQL sent to the
  warehouse, its literals, physical table and schema names, and the warehouse's error; only
  credentials (and, on `/status`, storage URLs) are redacted. Restrict `/status` and refusals to
  operators at the gateway ([extracts](extracts.md#findings)).
- **A package list carries how each package's last compile ended.** `lastCompile.error` (the REST
  [package lists](api-overview.md#package-lists) and MCP `list_packages`) is the error of the last
  compile that failed: credentials, storage URLs and server paths are removed, but it can name tables
  and quote the model. It is usually the text the failed request was answered with. Binding or
  clearing a build manifest also compiles an unversioned package's models again, so an error can
  appear though no request failed. When the package has a published surface, that error is fixed
  words that name no file, as is the one for a load that refuses some model files and serves the
  rest. A gateway whose users may query a package but not read its models withholds
  `lastCompile.error` from them. `lastReadFailure` is fixed words: what a database answered to a
  failed read, which can name users and hosts, is never in a list.
- **The API is unauthenticated by default.** Unless
  [bearer-token authentication](#bearer-token-authentication) is on, REST on `:4000` and MCP on
  `:4040` ask a caller for nothing: anyone who can reach the port can list packages, compile Malloy,
  and run queries against every connected database. With it on, anyone who holds the token can. It
  tells no end user from another, so network isolation or an authenticating gateway is still the
  intended control for users.
- **The admin listener refuses a page that reaches it by a name or an origin that is not its own.** It
  answers only a `Host` that is loopback or in `PUBLISHER_ADMIN_ALLOWED_HOSTS`, and refuses a request
  whose `Origin` is another origin or whose `Sec-Fetch-Site` is not `same-origin` or `none`, so a
  DNS-rebinding page and a cross-origin page cannot drive it from a browser on the same machine or
  network. A request with neither header (a script, `curl`, the control plane) passes: this is not
  authentication. What stays readable to a request with neither header is `/health*`, with strict
  readiness's package names unless a bearer token is set, and, on an admin-only process, `/metrics`, but only on an IP-literal
  `Host` (a probe or scrape by pod IP); on a name, loopback and listed names included, and on any
  request with one of the headers, the listener's checks apply, because a rebinding page served
  over plain http sends neither header and its `Host` is a name. The main API and MCP check
  `Host` only while bound to loopback (the next point). A proxy that rewrites `Host` owns the host check, and a
  browser behind one is refused ([ducklake.md](ducklake.md#managing-ducklake-catalogs-the-admin-api)).
- **A main API or MCP listener bound to loopback answers only a `Host` that is loopback or an IP
  address.** Any other name gets `403 HOST_NOT_ALLOWED`, on every path. MCP binds loopback by default;
  the main API does with `--host 127.0.0.1`, and by default binds `0.0.0.0`, where `Host` is not
  checked and a rebinding page can still reach it. The check is also off while
  [bearer tokens](#bearer-token-authentication) are set, since such a page has none. A proxy, tunnel
  or forwarded port on the same machine that passes its caller's `Host` through is refused: have it
  send `Host: localhost`, or set a bearer token. From a container, use the host's IP address in place
  of `host.docker.internal`.
- **A publish can make the server fetch an https URL.** A package `location` that is an `https://` URL of
  a `.zip`, or a `manifestLocation` that is an `https://` URL, makes the server download from any host the
  caller names, so a caller who can publish can reach whatever the server's network can. (A GitHub
  `https://` location is cloned by git instead, which none of what follows applies to.) Link-local addresses (169.254.0.0/16, fe80::/10) and the
  cloud metadata names and addresses are refused where the host is resolved, on the first request and on
  every redirect hop, and the connection goes to the address checked. Private and loopback ranges are
  allowed, since operators host packages on internal servers, so the egress policy of the network the
  server runs in is the control for the rest. The download connects to the host directly and does not
  use `HTTPS_PROXY`, so it does not pass through a proxy that would apply a policy of its own; a server
  whose only egress is a proxy cannot fetch an https location. A download is cut off after five minutes
  without a byte and after an hour in all, so an origin that trickles bytes cannot hold a publish open.
- **A query reaches the host, not just the warehouse.** DuckDB runs in-process with its own
  defaults, so a model can read and write local files and open network connections. That is what
  lets a package read the Parquet beside it, and on a single-tenant deployment it is ordinary. It
  also means **one worker must not serve two tenants unless something in front of it rejects
  caller-supplied Malloy first** -- see Known gaps below for why the sandbox settings are not the
  answer and what is.
- **Package content is first-party code.** A package's models, notebooks, and `public/` files are
  treated as code the operator chose to run, the same way you would treat your own web app
  deployed on your own origin. Publisher does not scan, sandbox, or vet them.
  A package's workflow instructions and skills are served without authentication too. Every file
  of a skill in a declared skill set is listed and served over REST and MCP (`get_skill_set`,
  `get_workflow`, `get_skill`, the `…/skill-sets`, `…/workflows` and `…/skills` routes), not only its text: Markdown inline, any
  other text file on request, a binary file as its size and a message. The exceptions are what the
  skill's `.skillignore` matches, dotfiles and dot-folders, `node_modules/` and `__pycache__/` (no
  pattern brings those back), `.malloy` and `.malloynb` files, and, withheld because an agent
  computer reads them with authority, a `SKILL.md` below a skill's root and `CLAUDE.md`,
  `CLAUDE.local.md`, `AGENTS.md` and `publisher.json` anywhere in a skill. A file under `assets/`
  is served like any other, so an asset is as readable as the skill's Markdown; a link, a `..`
  name or a case collision under `assets/` sets the whole skill aside instead. `.skillignore`
  curates what is served and hides nothing from someone with the package, so keep a secret out of
  a skill directory. The caps in the [Budgets](agent-skills/authoring-skills.md#budgets) table bound it, as do
  the realpath rule at load (nothing that resolves outside the package is listed) and a re-check of each listed file
  on every read. A read opens the file once without following a link, refuses anything that is not
  a regular file within the cap, reads at most its size plus one byte through that descriptor, and
  serves it only if it still hashes to its recorded sha256. That hash is also the guard against a
  parent directory swapped for a link after the load, which a path check on the read would not
  catch, so a swapped directory serves nothing.
- **A `SKILL.md` is served as written, so a skill can carry `hooks` or `allowed-tools`.** No route strips
  frontmatter, so an author's `allowed-tools`, `hooks` or `model` key reaches whoever installs the file
  unchanged. Publishing is unauthenticated, so on a shared Publisher anyone who can publish a package
  reaches the people who install its skills. What protects an installing user is the install rule, which
  the `get_workflow` and `get_skill_set` descriptions and the bundled `malloy-run-workflow` skill state:
  write only `name` and `description` into the installed file's frontmatter, taken from the entry's
  fields, then the text after the file's own frontmatter, and name any other key the file carried to the
  user. An installer that keeps the file's frontmatter gives up the bounded reader's protection (the server's own size-capped, expansion-limited read of the frontmatter, whose `name` and `description` the installer writes instead of parsing the file's own), and the
  server cannot enforce the rule for it. Publisher itself runs nothing from a definition, but an
  installer writes a skill's package-authored `scripts/` (and any other listed file) to the user's
  disk, where the skill tells the agent to run it: the install copies the bytes unread, so the user
  is trusting the package author, and the sha256 only proves the file arrived as listed.
- **A package's Malloy reads only its own package's files.** The same realpath rule bounds every
  file the compiler reads for a package's models (an `import`, a `.malloynb`, a data-styles
  file) on every compile: the load and its worker, a reload, `/compile` and MCP `compile_model`
  at every scope, the build plan, and the generated build and served-copy models. A `file:` URL
  is read only when its realpath is the package root or inside it. For a versioned package the
  root is the version's own directory, so a version cannot read its siblings or the directory
  that holds them. Both sides are resolved, so a package watch mode serves from its source directory, or
  through an older release's watch-mode link, reads its own files and a `../` between the package's own directories still works. A `../` that
  climbs past the root, an absolute path, a symlink inside the package that leads out of it, and
  any scheme but `file:` are refused. The refusal is one fixed message, "imports must stay inside
  the package", with no path in it and the same whether or not the target exists, so an import
  cannot probe the server's disk. A path outside the root as given and its realpath is refused
  before the filesystem is asked about it. A model or notebook file that is itself a symlink
  out of the package, dangling or not, is refused the same way, as a compile error rather than
  an outage. The walk that lists a package's files does not descend into a directory link that
  leads out. A model's saved text, read back for a report, a lint or `/compile` append, goes
  through the same reader; text the served copy and the chained build read back from a compiled
  model is read only from the files that model compiled from, and the chained build follows the
  imports the compile resolved, never text that merely looks like an import. Virtual files (a request's overlay, `/compile`'s `__compile_check.malloy`, the
  generated companions) are served from memory before the disk is asked. This bounds the
  compiler, not the query: SQL a model runs through DuckDB (`read_text`, `read_blob`,
  `read_csv`, `read_parquet`) reaches the filesystem through the connection, and is confined
  by the connection's DuckDB lockdown instead: the sandbox to its package, an environment
  connection to its environment directory or its data paths (see gap 6).
- **A package's `publisher.json` is read and written only as a file inside the package.** A
  manifest that is a link out of the package, to anything or to nothing, a directory, or a file
  Publisher cannot read, gets one answer, that the manifest does not exist, and none of what it
  leads to is echoed: an invalid manifest's error names the kind of value, never the value or
  the parser's quote of it. The versioned publish reads the declared version the same way. A
  PATCH never writes through a link: a `publisher.json` that leads outside the package is refused
  with 400, and any other is replaced through a temporary file and a rename, so a link (one
  inside the package, or one that appears in between) is replaced by the file rather than
  followed. An update that changes nothing in the manifest leaves it alone. A report write (`PUT …/models/{path}`) onto a link
  planted at the file, or onto a dangling link on the way to it, is refused with the answer a
  link out of the package gets, before anything about where it leads is looked at.
- **A copied package keeps its links as written.** Every copy of a package tree (an install
  from a local location, an environment's packages at boot) copies a symlink verbatim, so a
  relative link inside the package still leads inside the copy, and is served, rather than
  being rewritten to an absolute path back into the source, which the rule above refuses.
- **Where a link leads is decided as the kernel decides it.** A path that does not resolve is
  walked one component at a time, and a `..` after a symlinked directory steps to the parent of
  that link's real target, not to the parent its spelling suggests. So a link whose text climbs
  back through another link is judged by where opening it would really go. The walk starts at
  the package's real root and never looks at a path outside the package: a step into a directory
  that is neither inside the package nor an ancestor of it is refused before it is looked at, so
  a path that goes out and comes back, through a directory that exists or one that does not,
  gets the same refusal, and a target outside the package that does not exist is refused exactly
  like one that does. Every lookup Publisher makes through a path a package author controls uses this
  walk: model and notebook reads, the package listing and its data probe, `publisher.json`,
  the content hash, the retrieval prompt files, workflow instructions and skill sets and
  their files, the report write path, and the files of an HTML data app. When the walk stops at a
  missing directory, only that point and the next name are opened, never the rest of the
  spelled path, so a directory appearing there afterwards cannot carry the open out. (A symlink
  appearing there, or at a component already checked, between the check and the open still
  could; only someone changing the served tree at runtime can arrange that.)
- **Registering a package is an operator action.** Packages come from `publisher.config.json` or a
  `POST` to the packages endpoint. That endpoint is gated only by `frozenConfig`, so on a
  reachable server with the default config it is open — but so is the query API, and an attacker
  who can register a package can already read the data directly. Set `"frozenConfig": true` to
  close registration on a deployment where that matters. A `.zip` environment or package that
  contains a symlink entry is refused, and nothing from it is left on disk, because the
  extractor would otherwise follow the link out of the destination directory.
- **Writing a report is an operator action too.** `PUT …/models/{path}` — the builder's save —
  writes a report file into a package and reloads it. It compiles the text before writing, and is
  gated by `frozenConfig` like package registration; it has no authentication of its own, so on a
  reachable server it sits behind the same gateway or is closed by the same setting. An attacker
  who can reach it can already register a package, so it opens no door that was shut. A report may
  live anywhere in the package (its layout comes from its tags, never its folder), so the endpoint
  is confined by what a file is rather than where it is:
  - **Create** (no `expectedHash`) is allowed at any `.malloy` path that does not exist yet, under
    the same lexical path check as every other route (no `..`, no leading `/`, no dotfile segment),
    outside `public/`, and never at the root `index.malloy`. The text must carry an artifact tag
    (an `artifact` property on a `#` or `##` tag line, outside a string), or it is refused with 400
    before compiling. Missing directories are created inside the package root only: the nearest
    directory that already exists, and the file itself when it is a link, is resolved through
    `realpath` before anything is read through it and must lie inside the resolved package root
    and outside `public/`, so a symlink cannot carry a write out of the package or read a file
    outside it into the precondition. The root `index.malloy` is refused whatever its case. A
    create that is rolled back removes the directories it made; a rollback that itself fails is
    logged as an error and answered 500, saying the package may serve the new text.
  - **Replace** (with `expectedHash`) is allowed only for a file the package currently reads as a
    report (a tagged `.malloy`, including a tagged grid report with no tiles yet) whose text on
    disk still carries the tag. A model, an untagged file, a `.malloynb`, the root `index.malloy`
    and anything in `public/` cannot be overwritten, wherever they live, and are refused with 400,
    including a file whose only tag is commented out. So the endpoint can add files in more places
    than before, but can modify only what it could already modify: reports.
  - The tag is read off the text by the same reader discovery uses on the compiled model (its
    model-level notes), so a write whose only `## artifact` sits inside a `/* */` block comment or a
    string is refused with 400 before it compiles. After the reload the written file must be a
    report (served, or a grid report with no tiles yet), or the write is rolled back, so no
    untagged file lands anywhere. Two reports may share a
    basename, since a report is identified by its path, so no name is refused. The compile-first
    gate is per file, and the reload verify checks only the written model, so a model that imports
    the written file is not checked. The text goes through the same caller-text guard as
    `/compile`, so a save that declares a real `#(authorize)` or `#(access_filter)` gate outside
    prose is refused with 400; gates live in the model file.
- **Error bodies name the server's own paths, deliberately.** A filesystem access the server
  cannot make (`EACCES`, `EPERM`, `EROFS`), or a write that runs out of space (`ENOSPC`, `EDQUOT`),
  answers 500 naming the errno, the operation and the path, and `/api/v0/status` names a server root it cannot write in `initError` and the failing
  path in a `loadErrors` entry. Those are the server's own paths -- a mount the operator has to fix -- and
  the message is composed from the errno's fields, never copied from a driver or an SDK. Every
  other 5xx keeps the generic body, because its message can carry a warehouse host, caller SQL
  or a connection string, and a recorded load failure never says more than the response did.
  A caller who can reach the port can already register a package at any readable path, so
  naming the path of a refused one widens nothing; it does mean an unauthenticated reader of
  `/status` learns the layout of the server's data directory, which the gateway in front is
  expected to keep from the public.
- **Error bodies name no storage path.** Driver text that reaches a caller (a 4xx body, a Malloy
  error, compile diagnostics, MCP error text, a run's recorded errors, `/status` `loadErrors`) has
  every object-store and HTTP URL replaced with `<storage path>`, and the server log masks a signed
  URL's signature, credential and token. An object store refusing a read (`HTTP … error on
  '<url>' (HTTP 401|403)`, and Azure's and DuckDB's other forms) answers 403 on the query and raw `sqlQuery` routes, naming the source or connection the caller
  read and no URL: `STORAGE_ACCESS_DENIED`, saying the query is fine, only for a URL under a data
  path the environment configures, and `PATH_ACCESS_DENIED` for a path the query or model reads
  itself. The full text, bucket and path included, is in the server
  log.
- **A package's warnings can quote its model source.** Some `warnings` on the package read carry a
  compile error's text, which can quote the line of the model it is about. The finding that the
  build plan could not be derived is one of them; when the package has a published surface, it uses
  fixed words instead and names no file the package does not publish. The one for a model file a
  version refused always uses fixed words.
  A gateway that lets a user query a package but not read its models should withhold the package's
  `warnings` from that user.
- **A build plan names files and sources the package does not publish.** A host needs every name to
  decide which stored tables to keep, so the plan, and its `omittedFiles`, list them by file URL, server
  path included, whatever `index.malloy` publishes. A gateway should give the build plan to the
  host that builds the tables, not to a user who only queries the package.
- **A storage destination keeps signed request headers in DuckDB's in-memory log by default.** To
  measure what each extract read fetched, every storage destination's DuckDB instance logs its HTTP
  requests, URL and headers included, so a signed request's `Authorization` signature and session
  token sit in that log until it is emptied. The log stays in memory: it is never written to disk or
  to the server log, and the instance's lockdown refuses the logging functions to every statement
  but Publisher's own. `duckdb.storageReadStats` (`PUBLISHER_DUCKDB_STORAGE_READ_STATS=false`,
  `--no-duckdb-storage-read-stats`) turns the logging off. It is read when a destination's instance
  opens, so the change takes effect after a restart or a destination edit. See
  [access-record.md](access-record.md#storageread).
- **A `managed` DuckLake connection reads only its catalog's `main` schema, the schemas its
  `readableSchemas` lists, and the schema each storage destination over the same catalog writes
  into.** Its storage credential reaches only those schemas' files, and because
  DuckLake answers some reads from catalog metadata alone (columns, row counts, file statistics,
  listings, inlined rows), SQL on it is also held to those schemas before it runs: a `.table()` or
  `.sql()` source when the model compiles, a raw SQL expression when the package loads, and raw SQL
  at its route. Any other schema or catalog, the
  metadata catalog, DuckDB's catalog views and functions, `DESCRIBE`/`SHOW`/`SUMMARIZE`, and table
  functions other than `range`, `generate_series` and `unnest` are refused, as is a table name that is a
  path, glob or DuckDB catalog name however it is qualified; on a local data path its file allowlist
  is those schemas' files, as its secret is scoped elsewhere; and its schema listing
  shows only `main` and the listed schemas (`packages/server/src/service/connections/managed_catalog_scope.ts`). DuckDB and DuckLake
  offer no attach option that hides a schema, the metadata, file statistics or inlined rows from a
  read-only attach, so this check is the control. A storage destination's own session still reads
  every schema.
- **Governance is mostly a modeling concern.** `#(authorize)`, `#(access_filter)`, given-scoped
  row-level access, and a package's `index.malloy` surface constrain what a _model_ exposes. They are
  real, and they are the right place to put data policy. They are not end-user authentication:
  a given is whatever the caller sends.
  One request-level exception, and it is load-bearing: `x-publisher-bypass-authorize` carrying
  the value of `PUBLISHER_AUTHORIZE_BYPASS_SECRET` skips gate evaluation on BOTH routes outright —
  the `#(authorize)` lock as well as the `#(access_filter)` filter — for trusted data-management
  callers (indexers). With that variable unset the bypass is refused, so
  the default is closed; a deployment that configures the secret removes the header from every
  inbound request at its gateway (see "Headers a gateway must strip" above) — see
  [authorize-bypass-deployment.md](authorize-bypass-deployment.md). It is the one place where a
  request, not a model, decides whether governance applies.

The corollary that keeps coming up in design review: **a feature cannot be made safe by
sandboxing it if an equivalent capability is available unsandboxed next to it.** Isolation is
worth building when it closes a boundary, not when it decorates one of several open doors. This
is why the custom JSX dashboard sandbox was cut after it was built and working — see
[malloyyo-dashboards-design.md](malloyyo-dashboards-design.md#custom-jsx-components-cut).

## A package location's fetch

A package location, and a signed `manifestLocation`, is a URL the server fetches (an https `.zip`, a
`gs://` or `s3://` prefix). Who names it, and what the fetch refuses. Everything below about addresses,
connection pinning and `HTTPS_PROXY` is the guarded downloader's, which reads an https `.zip` and an https
build manifest; a GitHub `https://` location is cloned by git (`GitPackageSource`), which has none of those
guards and is as exposed as git is to the network it runs in.

- **The URL comes from an admin route.** A publish, a configured package and a manifest bind are made by
  the gateway's operator or by the host it authenticates, never by a tenant's model, so the caller is
  already trusted to name where a package comes from. Package content does not name an `https://`
  manifest: a version's manifest is the one a request binds it to, so its `publisher.json` is never read for one,
  and a package with no versions, which does read the field, never binds an https one it names (it is logged and
  the package serves live), so no package content causes a fetch of an https URL, a private address included. A
  reload keeps the manifest the package bound, so the rule holds there too. (A `gs://`, `s3://`, Azure identity
  or local `manifestLocation` in a package's own `publisher.json` is a known gap, below.)
- **Metadata ranges are refused.** An https fetch refuses link-local addresses (`169.254.0.0/16`, which
  holds the AWS, GCP, Azure and EKS Pod Identity endpoints, and `fe80::/10`), Alibaba's and Oracle's
  metadata addresses, Azure's WireServer (`168.63.129.16`), the EC2 and GCP IPv6 metadata addresses,
  and `metadata.google.internal`, on the first request and on every redirect hop, whether the address is written
  or reached by name. An IPv6 form that carries one of those IPv4 addresses is refused by what it carries
  (mapped, SIIT, compatible, the well-known NAT64 prefix and 6to4), so private IPv4 behind a NAT64 gateway
  is still reachable, as it is directly. The local-use NAT64 prefix `64:ff9b:1::/48` is refused whole, private
  IPv4 behind it included: RFC 6052 embeds the address four ways in it, so a decode of one layout would let
  the metadata address through another.
- **DNS rebinding is closed.** The guard checks the address the connection is made to, not a lookup made
  beforehand, so a host that answers one address to a check and another to the connection reaches only
  the checked one.
- **Private ranges are allowed, by design.** Packages are hosted on internal servers, so a loopback,
  RFC 1918 or other private address is fetched. This differs from `allow.proxyConnections`, whose
  Publisher-to-Publisher connections are denied unless an operator turns them on: those connections are
  authored by tenants in their own connection config, where a private address is an attack on the network
  the server sits in, while this URL is supplied by the admin who runs the server. A deployment that
  cannot trust the callers of the admin routes does not expose them.
- **The answer names no upstream status.** A refused or unreachable package archive is answered with its
  class (`PACKAGE_FETCH_FAILED`, 424 or 502, for an Azure Blob Storage archive as for the others), and a refused or unreachable build manifest with
  `MANIFEST_UNAVAILABLE` (400 or 503 with `Retry-After: 5`), and neither names the status, errno or
  response body the host gave, so the route is no probe of what an internal host answers; the server log
  keeps the detail. A manifest that does not parse answers a fixed "not a JSON manifest" for every source
  (https, object store or file), never the parser's text, which quotes the body.
- **Certificates are always checked.** The guarded request sets `rejectUnauthorized: true` itself, so
  `NODE_TLS_REJECT_UNAUTHORIZED=0`, set for anything else, does not turn certificate checks off for the one
  path that puts a bearer credential in the URL.

## Row-level access: rows are protected, the schema is not

This section is about `#(access_filter)` specifically. It is a row filter (see
[authorize.md § Row-level gates](authorize.md#row-level-gates)): its expression is grafted onto the
source and evaluated with the query, so a caller it matches nowhere reads zero rows rather than
being refused. `#(authorize)` is the other route and does not make this trade — it is decided
before the caller's query compiles and answers 403. The trade below is the price of a filter, and
a source that should not answer schema questions to outsiders wants a lock as well:

- **Rows are protected; the schema is not.** A filtered source is readable-but-empty rather than
  403 for a caller it matches nowhere. Any caller with package read can therefore name such a
  source, compile against it, and enumerate its columns through compile errors. That is accepted
  on purpose — resolving a gate out of untrusted text before compiling it is exactly the
  resolution-from-text this design already refuses elsewhere (see
  [authorize.md § Security model](authorize.md#security-model)). Adding `#(authorize)` closes it
  for the caller the lock refuses, since that decision happens first.
- **A filter's denial is 200-with-zero-rows.** A consumer keying its own logic on a 403 does not
  see it. On this route a 403 means only that the filter could not be _attached_ — not that a
  caller was denied by it.
- **Fail-closed is the only backstop.** A row filter has no boolean admission to fall back on, so
  every path that cannot _apply_ it denies instead — a gate whose column doesn't resolve at the
  entry point, an unresolved given, a compile that throws. There is no "serve unfiltered" failure
  mode.
- **The gate's own structure is still scrubbed.** Accepting schema disclosure above is not
  accepting ACL-model disclosure: a gate reading `childtable.name` names a relationship the caller
  may not otherwise see, so a failure to attach the gate returns an opaque error naming no column,
  join, or expression — only the source.
- **A gate is evaluated with the query it is grafted into.** A gate on a field computed from a
  timestamp follows the query's `timezone:`; served answers match a live run. Gate on a column that
  already holds the date or key. A gate inherited through a `->` derivation filters the base's rows
  before the derivation runs, so the derivation's `all()`, window functions, `limit` and renames see
  only the caller's rows; where it cannot be applied there (a base that hides the gate's column) the
  query is denied. See
  [row-level-access.md § Where a gate is evaluated](row-level-access.md#where-a-gate-is-evaluated).
- **A row-level gate's given values land in the warehouse query log.** The filter is inlined
  (`WHERE org_id IN (7, 8)`), not parameterized, so every caller's group set appears verbatim in
  the warehouse's own query logging. Weigh that when deciding what a given carries — a group set
  is a smaller disclosure than the rows themselves, but it is still a disclosure to whoever reads
  that log.
- **`/compile` returns a row-gated source's compile errors without evaluating the gate.** There is
  nothing to filter on a request that returns no rows, so a row-level gate on that door denies
  outright whenever the submitted text has a runnable query — including under `includeSql`, which
  would otherwise be a SQL oracle. But text that compiles only source DEFINITIONS has no run target
  to resolve, so no gate is evaluated and the caller gets `problems` back. That is the first bullet
  applied to `/compile` rather than a separate hole: it discloses schema, not rows. It is called out
  because the row-level change is what made it reachable — a whole-source gate denied on the source
  name before compiling anything.
- **A stored table holds every caller's rows, with no gate.** A materialized source under its own
  row-level gate (an `#(access_filter)`, an `#(authorize)` lock, or both) is built in the author's
  own warehouse with every row, and the gate is re-applied each time Publisher reads the table. Only
  reads through Publisher are gated. Anyone who reads the table directly reads every row
  ([materialization.md](materialization.md#the-served-copy-materialization-v2)). An extract's copy
  in a storage destination holds the rows of a query read for no caller, and its gates are enforced
  per caller over the copy ([extracts.md](extracts.md)). Tables are named predictably, by package
  and source. Gates apply only to reads through the model. Model text is held to its own package:
  a `.table()` path, a `.sql()` source or a `sql_*` expression reads no table of a destination's
  schema but its own package's extracts, through their targets, at the bound snapshot: never
  another package's extract, a stored table there, or a table at a version its package does not
  bind. Anything else fails the load, or the statement, `extract-read-out-of-scope`
  ([extracts.md](extracts.md#what-model-text-reads-in-a-destinations-schema)). Model text cannot
  read another package's extracts; to share them, read through the owning package's sources, over
  its API, where its gates apply. That holds on a `managed` connection and on the connection a
  package extracts into; a connection that reaches a destination's catalog any other way (a DuckLake
  or DuckDB connection an operator configures over it, or a `setupSQL` that attaches it) reads its
  tables as any reader of the database may, so keep such a connection away from packages. Raw SQL is not held so: a `managed` connection's raw SQL routes and table routes read
  the destination's schema, and any connection that reaches a destination's catalog, data path or
  DuckDB file reads its tables by name, every caller's rows, with no gate. So who may reach such a
  connection through raw SQL or a table route is the gateway's and the operator's to decide, as it
  is for the destination's own credentials. Publisher warns at environment load when a DuckLake connection other than a
  read-only `managed` view names the same catalog and metadata schema as a destination, or a data
  path that overlaps the destination's; that check is not exhaustive (a DuckDB connection attaching the
  destination in its `setupSQL` is not caught).

- **No stored table is built over a gate reached through a join.** A build goes past only the
  gates it keeps on every read: the entry point's own proven row filter, or an `#(authorize)` lock
  on its own `extend`/`->` chain (declared on it, or inherited from a source it extends or derives
  from), and, for a `#(rollup)`, its base's own gates over grain dimensions and locks that read no
  row field. No materialization mechanism (`#(materialize)`, a persisted view or named
  query, a `#(rollup)`, on either tier) builds a table over any other `#(access_filter)` or
  `#(authorize)` gate it can reach, and a gate reached only through a join is always one of those
  others: the source is refused and answered live. This is deliberate, although a live query on the joining
  source does not apply the joined source's gate (a gate follows the entry point's `extend` and
  `->` chain, never a join). The table would hold the joined source's rows at rest, where readers
  outside Publisher's governed path can reach them (a storage destination's files, another package,
  a data app). It would keep the rows an old gate admitted until its next build, however the gate
  changed in between. And `#(carries)` and classification would have to treat it as exposing the
  joined source's fields. See
  [materialization.md](materialization.md#a-gate-reached-through-a-join-is-never-frozen).

- **A version's tables are checked after it starts to answer** (0.30.0). A published version compiles
  from the column types its input contract holds, and a check then compares them with the tables
  ([inputs.md](inputs.md#4-the-binding-check)). Until the first check after a load ends, a gate, an
  `#(access_filter)` or a classification over a column that changed type while the version was not
  loaded is applied as the contract describes the column. Drift an earlier check found is refused
  from the first answer. The check normally takes one schema read per table, after a wait for its turn.
  At most four checks run at once in an environment, and two that read one connection, so after a restart
  the wait grows with the number of versions loaded, most of all when many read the same connection.
  One that cannot finish is stopped, its tables after `packageLoad.jobTimeoutMs` (two minutes by
  default) and its extracts after that or 30 seconds for each four of them, whichever is longer. It runs
  again, first about two minutes later and then less often, up to every 30 minutes. To admit no query
  before the check, have an operator call `POST …/versions/{versionId}/checks`, or reload the version,
  before the gateway routes queries to it, and see that no input is reported as
  `load-check-incomplete`.

- **Inlined rows are not files.** A DuckLake catalog that records a `data_inlining_row_limit` above 0
  keeps a small table as rows in its catalog database, where a read-only view or storage secret
  scoped to the catalog's files does not reach to keep a reader out, so a stored copy of a gated
  source could be read past the gate. Publisher records 0 on every catalog it creates and warns
  (`ducklake-data-inlining-on`, in the log and on each package storing there) about an existing one
  that records more; it never changes an existing catalog's setting. See
  [DuckLake](ducklake.md#how-publisher-attaches-a-ducklake-catalog).

### Stored tables read past a gate

A gated query answered from a stored table is held, by one decision (`admitRead`), to the rules
every stored answer meets (the caller's own filters, the result's order and grouping) and to the
gate's own: whether the leg and every table it read keep the gate, and whether every column the
gate reads is stored exactly, without a zone, and compared as its source compares it. A gate fact
that cannot be read answers live. The list is in
[materialization.md](materialization.md#the-rules-a-stored-answer-is-held-to).
The gate itself is still proven by `govern()` on every answer, and it holds only on reads through
Publisher, never on a direct read of a destination.

### Stored tables and warehouse-side access control

Publisher's own gates are evaluated per request; the warehouse's are not, for a stored table. The principal a connection runs as is not part of a stored table's identity, so one stored table serves every principal on the connection, built with what its first builder could see. A connection whose principals see different rows (warehouse row-level security, masking policies, authorized views) must not use stored tables, or must be split into one connection per visibility class. See [materialization.md](materialization.md#one-stored-table-serves-every-principal-on-a-connection).

## Where author code executes today

One surface runs author-written JavaScript, and it runs it with everything the viewer has.

**HTML data apps** (a package's `public/` directory) are served as top-level documents on the
same origin as the REST API. The consequences follow from that and are all intended:

- Page JavaScript can call any same-origin endpoint directly. `Publisher.query` is a convenience
  wrapper, not a capability boundary.
- Requests carry cookies (`credentials: "include"`), so a page acts with the viewer's authority
  wherever a gateway has established one.
- The only CSP on these documents is `frame-ancestors`. There is no `script-src`, so a page may
  load and run anything, including third-party scripts.
- The routes are unauthenticated, and only `public/` is reachable. Path traversal is blocked
  lexically and again by the package's own path walk, which never looks outside the package.
  `public/` itself is resolved against the package root: a `public/` that is a link out of the
  package serves and lists nothing (403), whatever it leads to, while one that links inside the
  package (`public -> web`) serves. A file in it must resolve inside the real `public/`: a
  symlink escaping the directory returns 403 whether or not its target exists, and a page
  outside it is never opened, not even for its `<title>`.

**Reports carry no author-written JavaScript file.** A report (a tagged `.malloy`, of either
layout, or a legacy `.malloynb`) is Malloy, markdown and renderer tags. It is declarative, which
is what makes them reviewable in a pull request and agent-authorable. Keeping them that way is a
deliberate property, not an accident of scope. It is not absolute today: gap 3 below is where a
declarative artifact still carries author-controlled HTML.

**Ingest's dlt sources (proposed, not shipped; [ingest](ingest-design.md#7-execution-and-security)).** Once ingest
lands, a dlt child runs Python, but only the sources Publisher ships in the `-dlt` image, which a model configures and
never supplies. Every `dlt.*` setting is a launch setting the operator sets by environment variable or flag, never by
the config file, REST or a push. So publishing a package never runs code on the server. A model may name an address and
any credential of its environment, so a credential lists its `hosts`, and its secret is sent only to them and, for
OAuth client credentials, to the token address the credential itself names. Standalone, the child runs as Publisher's
own user and is not a sandbox.

**Process backstop.** An unhandled promise rejection, whether from a connection driver (a fire-and-forget cancel, for one) or from Publisher's own code, is logged at error and counted on `publisher_unhandled_rejection_total`, and the server keeps running, including a rejection inside a package-load worker. An uncaught synchronous exception still ends the process, because it can leave state half-written.

## Secrets in the store

Connection, storage-destination and sync secrets are kept in the store (`publisher.db`, or the
Postgres store). With `store.secretsKey` set they are encrypted at rest with AES-256-GCM. Without it
they are plaintext, so anyone who can read the server root, the Postgres schema or a backup of either
can read them, and each start warns `store_secrets_plaintext`. Set the key:
see [local-state.md](local-state.md#secrets-at-rest). Keep the server root and its backups as
private as the credentials in them. Encryption protects secrets from someone who can read the store,
not from someone who can write it: such a writer can still replace a secret with a plaintext value
of their own.

## Known gaps

Ordered by how much they would matter on a deployment that has put a gateway in front of
Publisher. Gap 1 is now fixed and is kept here, struck through, because the reasoning about
ordering is what the rest of the list is measured against; the others remain open.

**1. ~~Everything Publisher serves is framable by any origin, and the knob that looks like it
fixes that only covers part of it.~~ Fixed.** Both halves landed together, in the order this
section prescribed. One middleware now sets `Content-Security-Policy: frame-ancestors` ahead of
every route, so the Console catch-all, notebooks, dashboards, models and the Explorer carry the
same policy as in-package `public/` files — `PUBLISHER_FRAME_ANCESTORS` finally means what it
says ([#930](https://github.com/malloydata/publisher/issues/930)). The default is now `'self'`
rather than `*`, so a deployment is closed to cross-origin framing unless it opts in. A
deployment that embeds Publisher elsewhere sets that variable to its origins, or to `*` to
restore the previous behaviour deliberately.

**2. There is a token-shaped thing that authenticates nothing.** `Publisher.embed` appends an
`embed_token` query parameter, and `Publisher.setToken` attaches an `Authorization: Bearer`
header — and no server code reads either one. The docs describe signed embed tokens as a next
step, so this is unfinished rather than broken, but an affordance that looks like authentication
and is not is worse than its absence: it invites an integrator to believe a page is protected.
Either verify it or remove it until it can be verified. It also gates widening embedding to more
surfaces ([#931](https://github.com/malloydata/publisher/issues/931)).

**3. Package markdown is rendered without raw HTML parsing (closed).** The SDK's `Prose`, which draws
every markdown surface (text tiles, descriptions, notebook cells and an environment's About panel), runs
`markdown-to-jsx` with `disableParsingRawHTML: true`, so raw HTML in a package's markdown renders as text, and its `img` override renders a markdown
image (`![](url)`) as alt text only, so no image loads from a package-chosen server.
Link `href`s are scheme-checked as well, because packages can come from untrusted git or S3 sources.
A new markdown surface should go through `Prose` rather than call the library directly.

**4. Resize messages are not origin-checked.** Both the in-page host runtime
(`packages/server/src/runtime/publisher.js`) and the Console's data-app viewer
(`DataAppViewer.tsx`) validate `event.source` against the iframe's `contentWindow` but never
`event.origin`. Source-matching is the stronger of the two checks and the payload is a single
number, so the exposure is bounded, but the check is one line.

The light or dark messages make a different choice on each side. The Console's viewer takes
`publisher:color-scheme-request` and `-applied` only from its own frame and the frame's origin, and
sends the mode only to that origin. A page's runtime takes `publisher:color-scheme` from whatever
window framed it, at any origin, since the mode changes only how the page looks; it answers at the
origin the mode came from (at any origin before a mode has come, or when it came from an opaque one), and sends its request to the framing page's origin where the browser
reports it (`location.ancestorOrigins`) and to any origin where it does not. The request carries
nothing.

**5. MCP has no tenant scoping, so a directly-reachable worker must be single-tenant.** Every
MCP tool takes `environmentName` and `packageName` as ordinary arguments, and the two discovery
tools treat them as optional: `list_packages` declares an empty argument schema and walks every
loaded environment, and `search_database_schema` with no `environmentName` fans out across all of
them and lists each one's connections. That is deliberate (an agent with no prior knowledge has
to start somewhere) and it is correct on a deployment serving one tenant. It is a tenant
directory on a deployment serving several. The transport defaults now make MCP harder to reach
(loopback bind, no cross-origin by default), but neither narrows what a caller who does reach it
can enumerate, and `PUBLISHER_MCP_HOST=0.0.0.0` is exactly the setting an operator reaches for to use MCP
remotely. Publisher has no tenant model to scope these tools against, so until it has one the
control is a deployment constraint rather than code: a worker reachable by more than one tenant
must not expose MCP. The REST surface has no equivalent: every route is addressed under a
specific environment, and none returns the whole set.

**6. DuckDB is locked down, but org isolation inside one shared bucket needs scoped credentials.**
Caller SQL reaches DuckDB (a raw `sqlQuery`, on the package sandbox too), and so does model text
(`duckdb.sql(...)`, `duckdb.table(...)`). Every DuckDB instance Publisher creates now runs under one
of two policies, chosen by what the instance legitimately needs
(`packages/server/src/service/duckdb/duckdb_lockdown.ts`):

| Instance                                                                  | Policy                                                                                                                       |
| ------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------- |
| The per-package `duckdb` sandbox                                          | Malloy's `securityPolicy: "sandboxed"`: no network, no extension install, locked configuration, files confined to the package |
| An environment `duckdb` connection with only `setupSQL`                   | The same confinement as options (the environment directory), then its `setupSQL`, then the lock                              |
| An environment `duckdb` connection with `attachedDatabases`               | Its own setupSQL, attaches and secrets, then an allowlist (the environment directory and the URL scheme of each attached bucket), external access off, and the lock |
| A `ducklake` connection, and a storage destination served from one        | Its catalog ATTACH and scoped secret, then an allowlist of exactly its data path, external access off, and the lock          |
| A `motherduck` connection                                                 | Locked after open, like the networked readers                                                                                |
| A build session, or an admin table load                                   | Its own attaches, then the allowlist and external access off; not configuration-locked, and no caller or author SQL runs in DuckDB on it |

An allowlist that holds a URL also holds one file, never its directory: the CA bundle DuckDB
verifies HTTPS storage against ([`SSL_CERT_FILE`](configuration.md)). Model and caller SQL can read
that file, so it must hold certificates only, never a private key.

Under every policy: no file outside the allowlist (`..` and symlinks included), no ambient `AWS_*`
credentials (httpfs's env-seeded settings are blanked and its global S3 fallback is off), no
cloud-metadata or other non-allowlisted URL, no ATTACH of another catalog, no extension install or
load beyond what the instance's own setup loaded (extension autoload is off), no persistent
secret, and no `SET`/`RESET` once locked. On a locked instance, Publisher also refuses, before
DuckDB sees it, any statement that creates or drops a secret, that reaches DuckDB's logging or
profiling (which DuckDB's configuration lock does not cover), that runs SQL taken from text
(`query()`, a serialized plan, `IMPORT DATABASE`), or that introspects the instance's catalog,
settings, secrets, variables, pragmas or its own files (its file cache, spill files and
extensions), calls DuckLake's own functions or those that a BigQuery, Snowflake, MySQL,
SQL Server or MotherDuck extension adds, or `sqlite_query`, or reaches an attached database
other than through its tables (an attached database's Postgres system schemas,
`pg_catalog`, `information_schema`, `pg_toast` and `pg_temp_N`, included; DuckDB's own
`information_schema` and `pg_catalog` still read, except the `pg_settings`, `pg_database` and
`pg_prepared_statements` views over refused functions); author SQL that does any of these,
logging, profiling and SQL run from text included, is refused when the package loads. A Postgres database attached to DuckDB
(a DuckLake catalog, an attached database, a federated build source) is attached through a
temporary DuckDB secret that holds its user, password and client-key password, so its attach path carries no credential. It reads each statement with DuckDB's own
parser where the parser can serialize it, and every statement with a fail-closed lexical check
that re-reads comment and string text, so a construct read differently from DuckDB hides nothing.
Publisher's own renewal of a storage secret is the one secret statement it admits. The lockdown is part of each instance's configuration identity, so an instance is never
shared with a connection that needs a different setup or a different policy.

What it does not cover, so a multi-tenant deployment still has to:

- **Raw SQL is read-only; the connection's own work is not.** Caller and author SQL on a
  DuckDB-backed connection (the sandbox, and an environment `duckdb`, `ducklake` or `motherduck`
  connection) runs only as a single SELECT, CTEs included, decided by DuckDB's parser: at the
  connection SQL routes, and, for a model, when the package loads (a `.sql()` source must be one
  SELECT and a raw SQL expression one expression of one SELECT, or the package does not load). What still writes inside a connection's roots is the operator's `setupSQL`
  and Publisher's own work (a materialization build, a temporary table it creates around a caller's
  SELECT).
- **A single SELECT can still change state.** The gate decides by statement shape, so a SELECT
  that calls a function with a side effect is not always refused: `nextval()`, or a
  `ducklake_*` maintenance function, still runs. For a catalog that serves callers, a read-only
  attach is the control (a `ducklake` connection attaches read-only unless its config says
  otherwise).
- **An attached `s3` or `gcs` bucket allowlists its whole URL scheme.** These entries name no
  bucket, so a `duckdb` connection with one may reach any URL of that scheme, and the secret is the
  control: callers cannot create, replace or drop secrets on a locked instance, so the only
  credential and endpoint in force are the configured ones. Give such a credential access to the
  buckets the connection should read and nothing else.
- **`setupSQL` on a `duckdb` connection with `attachedDatabases` runs before the lock.** It runs
  first, with external access still on, because the attaches that follow it need the network.
  Allowing `setupSQL` (`PUBLISHER_ALLOW_DUCKDB_SETUP_SQL`) trusts its authors with the host for that
  connection; on a connection with only `setupSQL`, it runs confined.

- **Org isolation inside one shared bucket.** The allowlist confines a connection to its data path
  as DuckDB compares paths, and that comparison is not a security boundary for object-store URLs. A
  connection that runs author or caller SQL with a credential for a shared bucket can reach other
  prefixes that credential can read. Isolating orgs inside one bucket requires credentials the host
  scopes per org (a GCS Credential Access Boundary, AWS STS session policies, or a bucket per org),
  so the credential itself cannot read another org's prefix.
- **A remote path's `.` and `..` segments.** DuckDB's allowlist and a secret's scope compare a
  remote path's text, and the object store resolves `.` and `..` after, so `…/dir/../other/` passes
  a check for `…/dir/`. On a locked instance Publisher refuses a statement whose literal remote path
  has such a segment, percent-encoded or not, and refuses a configured location or secret scope
  with one. That is defence in depth: a path built at run time (concatenation, `chr(46)`,
  `replace()`) is not a literal and still reaches DuckDB. The boundary for a remote read is the
  credential's own scope: the SAS's container or path, the IAM policy, the role assignment.
- **Network reach through a database extension.** An instance whose own setup loads a database
  extension (the Postgres catalog of a DuckLake connection, an attached Postgres, BigQuery or
  Snowflake database) keeps that extension's own client, which DuckDB's external-access setting does
  not govern. Egress policy is the control.
- **The host's credential chain.** An instance whose own setup resolves the host's identity
  (`provider: credential_chain`) can resolve it again; the allowlist still bounds what it can read
  with it. `PUBLISHER_ALLOW_S3_CREDENTIAL_CHAIN` and `PUBLISHER_ALLOW_AZURE_CREDENTIAL_CHAIN` restrict
  which connections may use the S3 and Azure chains at all.
- **Relative reads in the sandbox** resolve against the process working directory for DuckDB's
  permission check, so the package's top-level names are allowed there too, unless the working
  directory already holds that name. A sandbox may therefore create, but never overwrite or read
  someone else's, a file of one of those names in the server's working directory; run Publisher
  from a directory nothing else reads. The names are taken when the instance opens, so a name
  created in the working directory after that is still allowed for that instance's lifetime. A relative glob over the package's top level
  (`'*.csv'`) is refused, because it lists the working directory; a glob in a subdirectory
  (`'data/*.csv'`), a named file, or an absolute path reads.
- **Windows** has no `sandboxed` policy (Malloy refuses it off POSIX, and its `local` policy
  refuses every file). There the package sandbox is confined to its package the way an
  environment connection with only `setupSQL` is: an allowlist, external access off, and the
  lock, without Malloy's own path checks.
- **MotherDuck** connections are locked like the networked readers, but are untested: they have
  not been exercised against MotherDuck with external access off. The lock fails safe: if any step
  of it, or a catalog read after it, fails, the connection fails with an error naming MotherDuck
  and the step, and is never served half-locked.
- **Malloy's restricted mode** remains the control for caller-supplied Malloy on a shared worker:
  it refuses `.sql()`, `.table()`, raw SQL functions, `import` and `##!` flags, and the query path
  uses it via `loadRestrictedQuery`. The DuckDB lockdown bounds what the SQL that remains can reach;
  it does not decide which SQL a caller may run. An egress policy denying link-local addresses is
  the network-layer backstop.

**7. An older version keeps its own governance.** A published
version serves its own files, so its own `#(authorize)` gates, row filters and `index.malloy`
curation. A gate or a hidden source added in a new version does not reach the older ones: a
request that names an older version with `versionId` is answered under that version's rules
until it is archived, and moving `latest` back rolls the rules back too. The MCP tools serve
`latest` only. Archive a version whose rules must no longer apply
([package-versions.md](package-versions.md#limits-worth-knowing)).

**8. The logs store, when on, is readable by anyone who can reach the server.** It is off by
default. With `PUBLISHER_LOGS_ENABLED=true`, Publisher keeps its own events in
`publisher_data/logs/logs.duckdb` and serves them through the built-in `logs` environment
([local-state.md](local-state.md#the-logs-store)). That includes every environment's callers, the
queries they ran (with the gates a refused query failed), and each MCP tool call's arguments,
which hold what users searched for and the Malloy an agent wrote. `#(secure)` given values, the
values of a tool call's `givens` and filter parameters, and error messages are not stored. A
literal written into Malloy text, such as `where: region = 'West'` in an `execute_query` query, is
kept as written, and so is the rest. The
environment has no gate of its own, and a path rule at a gateway does not cover it: the legacy
`/api/v0/projects/logs` routes reach it too, and the one `/mcp` endpoint takes the environment as a
tool argument, so `execute_query` on `logs` answers there. Turn it on only where every caller may
read every environment's activity, such as a server you run for yourself. To keep the history
without serving it, leave the store off and send the events to a collector with
`OTEL_EXPORTER_OTLP_ENDPOINT`: every event goes there whether the store is on or off, and with
the store off a tool call's record carries no arguments. `PUBLISHER_LOGS_TOOL_ARGUMENTS_ENABLED=false`
drops tool arguments only.

**9. The main API and MCP have no Origin check, and no Host check off loopback.** The admin listener
refuses a rebinding or cross-origin page (see [the trust boundary](#the-trust-boundary)); the main
API and MCP refuse a rebinding page only while bound to loopback, which the main API is not by
default. The
main API no longer serves copies of admin operations: 0.27.0 removed the storage destination's
`fileCleanups` and `POST /watch-mode/start` and `/stop`, so the operations an operator uses exist
only where the guard already is. The main listener has no Origin check today: it serves a
cross-origin development Console (`routes/main_app.ts`). The target is the same guard on every
listener, each with its own allowed list.

**10. A package's own `publisher.json` can name a non-https manifest, which the server reads with its own identity.** For a package with no versions, `manifestLocation` is read from the package content and bound at every load, so content can name a `gs://`, `s3://` or Azure blob location (read with the server's own cloud credentials) or a local path (a file read). This predates the https manifest, which such a package never binds (above); reading `manifestLocation` from package content is deprecated ([the register](deprecations.md#content-manifest-location)), and 1.0.0 stops reading it (as `location` already is not), leaving only a request to this server to name one. That removal waits on Publisher's install record, which keeps a location a request named apart from content: an unversioned `PATCH` writes `manifestLocation` into `publisher.json` (and stays until 1.0.0), so stopping the content read before the record lands would also stop binding what a request named. A slip edits `removeIn` in the register. The rule for an https manifest is made where an unversioned package binds, so it covers a tree an earlier release (0.26) installed and a local directory, a `file://` location or an absolute path alike.

## If isolation gets built

The mechanism to reuse already exists, preserved out of tree from the cut custom-JSX sandbox
(see [malloyyo-dashboards-design.md](malloyyo-dashboards-design.md#custom-jsx-components-cut)): an
`<iframe sandbox="allow-scripts">` in an
opaque origin, a `default-src 'none'` CSP with `connect-src 'none'` so the guest has no network
at all, a per-request nonce for injected state, and a postMessage broker in the trusted parent
that validates each run before executing it. It was built for dashboards and cut with them.

Pointed at HTML data apps instead, it would raise the floor for the surface that actually runs
author code (§Where author code executes today). It cannot be the default: an opaque origin breaks
`credentials: "include"`, direct `fetch`, and third-party scripts, which is to say it breaks
every page written against the current contract. The shape that fits is a per-package opt-in,
where a package declares it wants isolation and its data apps talk to the broker instead of to
the API directly.
