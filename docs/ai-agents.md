<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# AI Agents

## Overview

Publisher speaks the [Model Context Protocol (MCP)](https://modelcontextprotocol.io), so an AI agent can work with your Malloy models over a standard interface. Because a Malloy model already carries the business logic and the relationships between entities, an agent grounds its answers in your definitions instead of guessing at table and column names.

There are two ways in, depending on how the agent runs. An interactive session connects over [MCP](#mcp-server-port-4040). An agent working unattended that started the server itself cannot connect to MCP mid-session (its tool list was fixed before the server existed), so it uses the [REST API](#unattended-and-one-shot-agents-the-rest-loop) instead, which covers the whole workflow: discovery, query, compile, and reload.

Publisher exposes a single MCP server (port 4040) with the tools an agent needs: `get_context` to discover what the deployment exposes (environments, packages, sources, and the fields relevant to a question) and ground answers in real names, `search_malloy_docs` to search the Malloy documentation, `execute_query` to run Malloy queries, `search_database_schema` to find the right tables in a database you have not modelled yet, `get_status` to see what failed to load or is serving a stale model, and, for authoring, `compile_model` to validate a model change without running it and `reload_package` to make a saved change queryable. `get_skill` fetches task guides, including the ones a package's `default` skill set ships, and `get_workflow` and `get_skill_set` list or fetch the workflows and skill sets a package declares (adopted only when the user names one). `list_reports` and `show_report` put a package's reports in front of the user: a host that supports MCP Apps draws the report, filters and all, inside the conversation. It also serves the bundled agent skills as MCP prompts.

Any MCP-compatible client can connect: a desktop chat app, an IDE assistant, or your own script.

## MCP server (port 4040)

The server listens at `http://localhost:4040/mcp` (set the port with `--mcp-port` or `PUBLISHER_MCP_PORT`). Clients interact with it through tool calls.

### Discovery and grounding

- `get_context`: the retrieval tool, and the one to reach for. It takes typed `search_targets` — one per field or concept the question needs, each `{target_type, search_text}` — plus `scopes` naming the environment and package to search. A `search_text` that lists several things is searched as one phrase and finds few of them. A value the user named ("beer", "Denver") goes in `example_values` on the `dimension` target for its field (up to five); a `dimensional_value` target is for a value whose field you do not know yet. Send at most one `source` target per call: source targets share one ranking. **One call usually answers**: the response groups the matched entities under the sources that hold them, so there is no drill-down step. A source in the results is not every field it holds: when a field you need is missing, a target is in `unresolved_targets`, or a warning says results were cut, call again with `scopes[].source` naming that source and one target per missing concept. Omitting a target's `search_text` enumerates that type instead of ranking it, and a `source` target with no text is the catalog browse, which pages with `offset` / `next_offset` and returns thin cards carrying a one-line summary in place of each full doc. A search covers one package, named in one `scopes` entry: Publisher builds its retrieval index per package and lazily, so a search across packages would answer from whatever happened to be warm and could not tell "not modelled here" from "not indexed yet". So a search with no package searches nothing when more than one package is in reach: it answers with the package listing (`listing: "packages"`, every package, or the named `environment`'s) and a warning that starts `Search requires a package scope.`, telling the agent to call again with the same `search_targets` and one of those packages in `scopes`. A client tells this answer apart by its shape, `listing: "packages"` on a call that sent `search_targets`, not by the warning's text. When only one package is in reach, that one is searched, unless another environment could not be read: then that one package is listed the same way, since it may not be the one meant. A search whose `scopes` name more than one package is answered the same way, with only those packages listed and a warning that says a search covers one. They are checked as one entry is: a package not served here is an error, `environment` must agree with every entry, and one that failed or is still loading is named in a warning, or the call is an error when none of them is serving; several `scopes` entries for one package, or on a listing, are refused. With no `search_targets`, `get_context` lists instead: no arguments lists the environments, `environment` lists that environment's packages, a package in `scopes` lists its sources (with `package_info`, the package's description), and a source in `scopes` lists its fields: its own, then its record members (`delivery.city`), then those reached through a join. Every listing is alphabetical, ignoring case, and a `limit` cuts from its end, so a cut source shows the start of its fields, never a gap, and a long field list pages on with `entity_offset` and `next_entity_offset`, the way the browse pages with `offset`; a search's results keep their ranked order. A level with one choice is entered rather than listed.
- `list_packages`: what the server serves — every environment with its packages, alphabetically — which is where the names for `scopes` come from. Each package carries `lastCompile` (`result`, `finishedAt`, and `error` when it failed), so a package that does not compile is listed with why, and `lastReadFailure` while its last compile could not read the database, with the database's own error in `get_status`, or, for a first publish, only in its answer. It is the stored record, the same whatever is loaded; `get_status` reports what is loaded, loading or stale.

A retrieval response is a `sources` array, best source first. Each entry nests the entities that matched inside it, under a `source_info` describing the source itself.

`source_info.resource_id` is that source's identity: `environment`, `package`, `model_path`, and `source`. These are what you pass to `execute_query`, which spells them `environmentName`, `packageName`, `modelPath`, and `sourceName`. The names differ between the two calls; the values do not.

`source_info` also carries the source's `docs`, a `one_line_summary` cut from its first sentence, and its complete `joins` list. So the grain caveats and population rules a modeller writes on a source reach you whether or not the source itself ranked for your question. A `docs` string ending in `…` was truncated because the source is present only as the parent of a field that matched; when the source itself matches, its full text is returned. The model file always has the whole of it.

Because the `joins` list is complete, an empty array means the source genuinely declares none. Write the relationship inline rather than spending calls probing for one. A returned join carries its `relationship` (`one`, `many`, or `cross`) and the name of the source that declares it, so you can traverse it as `joinName.fieldName`.

Two `source_info` fields govern querying the source, and both are omitted when it has neither. `givens` names the model-level runtime parameters you may supply on `execute_query`, each with its type and declared default. `authorize` lists the `#(access_filter)` gate expressions in force, with the givens each one reads.

Read `authorize` as "this source is gated, and these are the givens to supply". Never evaluate it yourself. The list flattens gates carried in from a source's ancestors, they combine with AND rather than OR, and a gate the registry cannot attribute reports the fail-closed placeholder `"false"` that no author wrote.

Pass `givens`, the caller's givens as the trusted tier set them, and a source whose `#(authorize)` lock cannot admit the caller on the `#(secure)` givens is omitted ([discovery-and-access.md](discovery-and-access.md#discovery-under-a-lock)). Each entity carries a `data_type` where it has one, so you know whether a field can be filtered as a string or summed, and `classifications` when the model declares any with `#(classification)` lines or the field is derived from classified fields ([classification.md](classification.md)), so you know what the field is in the policy's words before you read it; an inferred set comes with `classification_inferred` and `classification_inputs`, the classified fields it was derived from. `aliases` names other spellings of that same field inside its own source, collapsed into one row. Pass `include_code` to get each entity's definition as `code`: a field's Malloy expression, or a view's definition as written. It is off by default, because a source's docs should say what a field means and a definition is long, and pinning `entity_name` in the scope turns it on by itself, since a caller who has narrowed to one entity is asking what it is. A field with no `code` under that flag is a physical column rather than a derived one.

The two enumerations are the same shape, carrying the same `joins`, with `ranking: "prominence"` in place of a score. A `source` target with no `search_text` lists the package's sources with no entities under them. Adding `source` to the scope, with field targets that carry no `search_text` either, returns that source's card with every entity of those types nested in it, so `limit` there buys fields rather than being spent on a source row you already had. One card per model path that resolves the source, not one card outright: a source is queryable at its own file and at every file importing it, and each of those is its own `resource_id`. Add `model_path` to the scope to narrow to one, and `entity_name` to narrow to a single entity within it. Note that the kinds in play come only from the targets you write: a scope alone enumerates nothing. That is for enumerating a source you have already chosen; it is not a second step a question needs, because a search call already returns each matching source with its fields nested.

A source that a `source` target found carries that target in its own `matched_targets` and no entity row for itself. No card, field or value carries a `relevance`, and a field carries a `match_reason` only to say it was served without the judge's check: the order of `sources`, and of the entities on a card, is the ranking. The response's top-level `ranking: "relevance"` names that order (best first); it is not a score. `ranking` is `"search"` when a ranking call the server was due to make did not answer: the order of `sources` is then search's. If no pick call answered, every field carries the unchecked `match_reason` and a warning says so; if only the call that orders the sources failed, the fields were checked and only their sources' order is search's. Branch on `ranking`, not on the warning's text.

When a response was cut short, or the package is stale, a top-level `warnings` array says so, one warning per fact. A truncation warning names how many entities matched and how many came back, so raising `limit` or narrowing the question is a remedy you can act on.

A ranked response is the answer of the search engine described in [configuration.md](configuration.md#how-get_context-searches), and carries more than `sources`. `sources` are in the order the judge put them for your question (send it as `user_prompt`), and each field names the targets it answers in `matched_targets`. `clusters` has one entry per source, with the targets it answers and its picks; `coverage` says which source answers which target when there is more than one; and `unresolved_targets` names every target nothing answered. That last one is the true negative: if your target is there, the package models nothing like it, so say the data is not there and look elsewhere, or ask the user. Rephrasing the same words will not help. Two warnings narrow that: a target whose matches were all on sources the answer leaves out (it keeps at most seven), and one no returned source answered while others hold matches for it. Each says to search for that target alone, scoped to the source you expect it on. A judge call that fails (or that the request's limit on model calls leaves unsent) does not drop its source: that source's top two search matches per target come back, each `matched_targets` entry saying the ranking step did not check it, with a warning naming the source. A target the judge answered with a different reading than the one you meant is the opposite case: read the cards' `docs`, then search again with the wording the docs use.

Every field returned is one search found and the judge picked; nothing is added beside the picks. Every source carries every field its judge call picked, whatever its place in the order. A field reached through a join (`customers.state` on `order_items`) is served like the source's own whenever the judge picks it, with the stored values it matched. Choose between sources by reading the `docs` on each card. If the judge was unavailable, a warning says so and the fields are search's top matches. With no judge configured at all, each target gets its top few search matches (three for a measure, five for a dimension), and a warning names each target that had more.

`aliases` reports one kind of redundancy the model contains: other spellings of that same field inside its own source, collapsed into one row. A model that renames a physical column without hiding the original leaves both in the schema, and `dimension: site is SITE` is one column indexed twice. The fold is decided by the compiled expression — a field whose whole definition is a reference to a sibling of the same source IS that sibling — so a derivation that merely happens to look like a rename is never folded, and neither is a reference that traverses a join to reach a different column. Hiding the raw column at the model level with Malloy's `include { internal: ... }` is better than relying on this: retrieval never sees a non-public field at all.

A dimension defined as exactly a one-hop join path (`dimension: region is account.region`) with no `#(doc)` of its own describes itself with the joined field's: its `description` is `account.region`'s doc, and `description_inherited_from` names the path, so you can tell a doc copied across the join from one written on the field. The path is in plain names (`source.region`, never backquoted), and a dimension defined as exactly another such dimension (`a_chain is a_res`) inherits the same doc and mark. `GET …/entities` reports the same doc on the field's `doc`, with the path in `docInheritedFrom`. A `#(doc)` written on the dimension wins, and an expression over the path (`upper(account.region)`) has changed its meaning, so it inherits nothing.

Nothing is folded ACROSS sources. Two sources exposing a same-named field are two different numbers — `in_store_sales.sales` and `online_sales.sales`, or a source and a filtered extension of it — so each is returned under its own card. Choose between them by reading the `docs` on each card, which is where the grain rule or the `where:` that makes the numbers differ is written; do not assume the first is the right one. A same-named field is not a shared definition, and an identical field-level `#(doc)` is not evidence of one, since an inherited field carries its parent's doc verbatim.

Every entity carries an `entity_id`: a stable `kind:source:name` key, scoped to the package. You do not write Malloy with it — a query is written from an entity's `name` and its source's name as `sourceName` — so if you are an agent answering a question you can ignore it. It exists for anything that has to say "the same entity" across two responses: an eval harness scoring retrieval against a list of expected entities, a cache, a UI highlighting what changed between two model versions. Those consumers were each assembling the key themselves out of kind, source and name, and they did not all assemble it the same way, so one deployment's `measure:orders:revenue` failed to match another's. It guarantees two properties callers relied on and neither of which held before: it is always three colon-separated segments, and a container is its own source, so a source is `source:orders:orders`, as is a model-level named query that declares none. It is not the `id` used internally by the index, which is a per-build sequence number that changes on every reload. A source has no `entity_id` of its own — its `resource_id` is its identity, and `source` within it is the third segment of every `entity_id` beneath it.

This response shape is shared with a hosted Malloy retrieval API's `get_context`, deliberately, so that a harness, skill or agent written against one works against the other and a retrieval score computed on a local Publisher is comparable to one computed against a hosted service. Two differences are worth knowing if you consume both. Publisher's `entity_type` is a superset: alongside the published `view`, `measure` and `dimension` it returns `join`, which is the point of retrieving joins at all, since an agent that cannot see a declared join concludes the model has none, and `query` for a model-level named query, which a `query` target finds alone (a `view` target finds views and named queries). And Publisher omits the hosted-only fields it has no way to mean anything by: `summary` needs an LLM summarizer, and `prominence` needs query-usage telemetry. Publisher does return `values`, the stored strings a `dimensional_value` target matched, from its own value index (see "Dimension value search" in [configuration.md](configuration.md#dimension-value-search)). Omission is in-contract on both sides, so treat an absent field as absent rather than as an error.

The catalog is the exception to all of this, and it is a different tool: `list_packages` returns an `environments` array, each entry naming its packages. This shape describes sources and has nothing to say about either, so the catalog keeps its own.

Question-level retrieval matches by keyword and stored values, and, on a server started with `PUBLISHER_RETRIEVAL_EMBEDDING_API_KEY`, by embedding similarity as well, which closes the gap between your words and the model's (`departure delay` finds `dep_delay`). The response carries a `retrieval` field: `"semantic"` when embedding similarity was part of the ranking, `"lexical"` when it was not (no embedding key; a `retrieval_reason` beside it says why when the server's credential file has no key for now). Beside it, `retrieval_model` names the embedding model and width, and `judge_model` the judge (`off` when none ran). While a package's search index is still building, a search returns no results and `retrieval: "indexing"` (with `retrieval_progress` and a warning), and asking again in a few seconds works; when the query cannot be embedded or the judge fails, the search is an error whose `retrieval_reason` says why and what to do. A long answer is paged: call again with the same arguments and the response's `next_offset` as `offset`. See "How get_context searches" in [configuration.md](configuration.md#how-get_context-searches).

- `search_malloy_docs`: keyword search over a bundled index of the Malloy documentation, returning matching titles, URLs, and excerpts.
- `search_database_schema`: discovery for the other direction, a database you have not modelled yet. `get_context` searches models that already exist; this searches a configured connection's schema, so an agent pointed at a warehouse can find the right tables and start a model from them. It is progressive the same way: no arguments lists the environments and their connections, a connection lists its schemas, a schema lists its tables, a schema plus a plain-English `searchQuery` ranks those tables by relevance, and adding `tableName` returns that one table with every column (the way past the per-table column cap). Each table comes back with its columns and a ready-to-use `source:` line. Ranking is lexical by default, and a search response's `retrieval` field (`"semantic"` or `"lexical"`) says which answered; set `PUBLISHER_RETRIEVAL_EMBEDDING_API_KEY` **and** `PUBLISHER_RETRIEVAL_EMBEDDING_CONNECTION_SCHEMA_INDEXING_ENABLED=true` for embedding similarity, and see [Semantic ranking for search_database_schema](configuration.md#semantic-ranking-for-search_database_schema) for exactly what that sends. With `tableName`, the one table also carries its columns' `nativeType` and `collation`, its `defaultCollation`, and its `stats` (row count, bytes and last modification, with `method`; a `rowCountBand` marks an estimate). Stats are never computed by counting rows here: a DuckDB or MotherDuck table answers DuckDB's own row estimate (`method: "catalog"`) as a `rowCountBand` from 0 to the estimate, a view or a table in a foreign catalog (an attached SQLite or Postgres) answers `status: "unsupported"`, and the stats route still counts on request. A read that fails is named in `warnings` while the table still answers. The tool returns metadata only, never row values, so to see what a column actually contains run `execute_query` against a model in a package that uses the same connection, with an ad-hoc query like `run: my_conn.table('sales.orders') -> { group_by: order_status }`. It needs an existing model to run against, because a table you have not modelled yet has none of its own.

### Query tool

- `execute_query`: run a Malloy query and return the results as JSON. Accepts `givens` for supplying values to model-declared [runtime parameters](givens.md). Beside the rows, the result says where the answer came from. `servedFrom` is the REST query route's value: `database` when a [materialized](materialization.md) table answered, `extract` when an [extract](extracts.md) answered the query or part of it (the path report says which parts), `live_fallback` when a stored read failed and the warehouse answered, `null` for a live answer. `path` is a compact copy of REST's path report: `servedBy` carries `kind` (`live`, `materialized`, `view`, `query`, `rollup` or `extract`), for a stored answer its `tier`, `tableId` and `via` (`served_copy`), for an extract answer `dataAsOf` (the oldest `dataAsOf` among the extracts the query read, so the answer is no fresher than that instant; no other answer carries it), and the package's materialization `mode` (a `MaterializationMode`, e.g. `local` or `published`; `simulated` under simulation); a live answer that had a table to try adds `firstSkip`, the skipped table's `reason` (the queried source's own table when one was skipped, else a rollup skipped for `MISSING_FIELD`, the one reason that says its grain covers the query, else another rollup's skip, with `GRAIN_TOO_COARSE` last; the first REST lists within each) (`NOT_BUILT`, `STALE`, `ROW_LEVEL_GATE`, ...), its verdict `code` when it has one, and a short `message`. It carries no candidate list, no SQL and no storage path, and a query a gate denies answers with the denial alone. For every table considered, read the full `path` on the REST route.

A tool error carries `reason` and, beside it, `details`: the fields the REST body carries beside its `reason`, under one key. A query on a refused source answers `reason: "SOURCE_REFUSED"` with `details.finding` (its `code`, `message` and `why`), and, when the source reads an extract, `details.extract`. A `SOURCE_REFUSED` is not retried on another replica, with one exception: `details.finding.code` `load-table-unbuilt` with `details.extract` present is an extract not built on this replica, worth one retry on another, which may hold a newer generation. Branch on those two; `load-table-expired` is never retried ([extracts.md](extracts.md#the-extract_-errors), "Retries").

### Authoring tools

- `compile_model`: compile Malloy source against a package and return structured diagnostics (`severity`, `message`, `model`, `line`, `character`) without running a query, so an agent can validate a change while authoring instead of firing a throwaway query. Positions are 0-based; `model` is the package-relative file a diagnostic points at. A `scope` parameter says what the source means, and picking the right one is most of using this tool well:
  - `"append"` (the default): the source is appended to `modelPath` and compiled in its namespace. Right for **new** definitions and queries. Positions are relative to the model file with the source appended, so a line in your text lands after the model's own line count. The text is checked against the model's **published surface**, so it may not declare its own data roots: `import`, `connection.table(...)`, `connection.sql(...)` and the raw-SQL function forms are refused with a 400 rather than compiled. Two further refusals have nothing to do with data roots: a `given:` declaration (a fragment may **read** the model's givens as `$NAME`, it just may not declare new ones), and a `##!` compiler-flag annotation, which would otherwise let a fragment enable a language feature the curated model did not. Build on the sources the model already declares, or use `"file"` / `"package"`, where the source _is_ a model file and those constructs are how it says what it reads. A notebook (`.malloynb`) `modelPath` is taken at this scope, and at `"package"` with no source, but not at `"file"`: here the text extends the model the notebook's code cells compile to, each cell extending the one before, which is the model a query on that path runs against. A problem in your text is placed at its line in your text, counted from 0. A notebook whose cells do not compile is refused with a 400 naming the problems, as a model that does not compile is.
  - `"file"`: the source is compiled **as** `modelPath`, replacing its on-disk content for the check. This is the way to validate an **edit** before saving — the append form collides with the model's own copy (`Cannot redefine '<name>'`) — and diagnostics land at the true coordinates of your text.
  - `"package"`: runs the same worker compiler and file selection as reload over every `.malloy` and `.malloynb` file, without swapping the result into the served package. An optional `source` acts as a what-if replacement for `modelPath`, so a change that breaks an _importer_ surfaces before you save it; a path that does not exactly match an existing file is warned and treated as new. It also reports the render-tag findings (code `"render-tag"`, or `"render-tag-check-failed"` for a model whose check did not finish) and the report, given and drill findings (each under its own `report-…` code) a reload would, and each `.malloynb` code cell the query route would refuse (code `"malloynb-cell-refused"`, at most 10 per notebook and 50 per package, with the rest named in `"malloynb-cells-unlisted"` summaries, one per notebook that lists some and one for the notebooks past the package limit, and `"malloynb-cell-check-failed"` for a notebook that could not be checked), at their own severity and with no position. It also reports the load's verdict on the package's materialization annotations: each line a load fails with as an error with its code (`rollup-not-mergeable`, for one), and each valid annotation the load leaves unbuilt as a warning (`rollup-not-built`, `persist-not-built`, …); `"file"` scope reports the same verdict when the file names a materialization route or the package plans a table, and warns when that check could not run. Warnings that need a real reload (storage, bound tables, explores, surface, discovery) are not reported. Diagnostics may name files hidden from discovery. No rows or SQL are returned, caller text remains subject to `#(access_filter)`, and a clean dry-run still needs `reload_package` after saving for the edit to serve.

  At `"append"`, the source has to stand on its own as top-level Malloy, and the two most natural ways to check an edit both fail for reasons that have nothing to do with the edit. A bare `view:` / `dimension:` / `measure:` is not a top-level statement (`no viable alternative at input 'view:'`), and resubmitting the source you are editing collides with the model's own copy (use `scope: "file"` for that). Text that parses only as a _continuation_ of the model's last statement — opening with `extend {`, say — is **refused with a 400** rather than compiled: the check that keeps append text on the model's published surface reads the fragment by itself, so text that cannot be parsed by itself cannot be checked at all. To check part of a source at append scope, either send the view body as a top-level query:

  ```malloy
  query: check is orders -> { group_by: status, aggregate: revenue }
  ```

  or wrap the fragment in a throwaway extension, which puts it in the namespace the real edit will live in:

  ```malloy
  source: check is orders extend { measure: aov is revenue / nullif(order_count, 0) }
  ```

  Both compile against the real source, so inherited measures resolve and `private:` fields stay hidden exactly as they would in place. An extension _adds_ to a source's namespace rather than overriding it, so a fragment reusing an existing view name reports `Cannot redefine` too; rename it for the check.

  One thing you cannot compile-check: submitted source may not contain a gate annotation outside prose on either route — `#(authorize)` or `#(access_filter)`, in any of the spellings Malloy routes — and one is rejected with a 400 rather than compiled. A source's own gate replaces the gate it would otherwise inherit from its base, so accepting one from a request would let a caller relax the author's access gate — see [authorize.md](authorize.md#security-model). There is no way to tell an author checking their own gate from a caller forging one, because the compile door has no caller identity to check. So a gate is validated by saving it and reloading: model load compiles every gate annotation in the package and reports a malformed one as a 424 naming the source. The 400 still reads the gate's text: when the gate breaks the grammar the load enforces (an `or`, a `not`, a comparison, a term on the wrong annotation), the 400 starts with the load's own refusal, word for word, so the mistake can be fixed before the save. The load's other gate checks (an unknown given or field, a join that fans out) need the compiled model and are reported only by the reload. Strip the annotation if you only want to check the rest of the edit.

- `reload_package`: recompile a package from its on-disk content so a source or view added after boot becomes queryable by name, without restarting the server. This is the other half of the authoring loop: validate with `compile_model`, save, reload, then query. Its `mode` says which path ran: `recompiled` (your on-disk edits), `reinstalled` (fetched again from the package's location, over them) or `unchanged` (a published version, which a reload cannot change: it checks the version's inputs for drift instead). A reload that fails to compile leaves the package's files alone and keeps serving the previously compiled model, returning the compile errors — which is also the loop for an edit carrying a gate on either route, since those cannot go through `compile_model`.

### Health

- `get_status`: the MCP analog of `GET /api/v0/status`, reduced to what an agent needs to judge health: `operationalState`, the server `version`, each environment's loaded package names, `loadErrors`, and `emptyReason` when the server found no config and is serving nothing. It carries no connection attributes or row data, and no locations beyond the config path `emptyReason` names. `loadErrors` is present only when something failed, and holds two different things. An entry without `stale` is a package (or, with no `package` key, a whole environment) that did not load and is therefore missing from `environments` entirely. An entry with `stale: true` is a package that IS loaded and IS answering queries, whose most recent reload failed to compile: it answers from the model compiled before that save, and its `message` is the compile error. Nothing else reports that second case, because the package reads as serving everywhere else, so call this before concluding a package is empty or missing, and after any model edit whose reload you did not run yourself (watch mode, or another process). Fixing the model and reloading clears the entry. A stale package's gates are the old model's too, so a query its old gate refuses answers 403 with a sentence saying the package answers from the model compiled before its last reload, when that reload failed, and that `loadErrors` has the error; the error itself is not repeated in the 403.

  `get_context` helps ordinary discovery along: its package listing names in `warnings` each package that never published and each whose last compile failed or could not read its database, and anything returned for a stale package carries a `warnings` entry saying the names predate the last save.

### Skills and workflows a package ships

- `get_skill`: fetch a task guide by name, or list the guides available. A skill is a whole directory, and `path` reads any file of it by its path from the skill root (`references/joins.md`, `scripts/check.py`); it defaults to `SKILL.md`, whose reply also carries the parsed `frontmatter` and `files`, every file of the skill with its size. A server older than `path` ignores it and answers with `SKILL.md`, so check that the reply's `skill.relative_filepath` is the path you asked for. A binary file comes back as its `bytes` and a message. Pass `scopes` (one `{environment, package}`) to include the guides in the package's `default` skill set (a package that declares none ships none); a package guide with the name of a bundled one replaces it for that package only when the `default` set's `overrides` lists the name, and `origin` on each entry says which. Unattended: `GET …/packages/{pkg}/skills` and `…/skills/{name}` (the `SKILL.md`; a package skill's other files are read at `…/skill-sets/{set}/skills/{name}/{file}`). A reply is held to 35,000 characters: past that, `files` is trimmed with a count, then the frontmatter, then the body. [packages.md](packages.md#skills) says which files a skill holds.
- `get_workflow`: with `scopes` alone, list the workflows the package declares in `publisher.json` (`name`, `description` and `skillSetNames`); with `workflow` too, fetch the resolved definition: `instructions` (the brief), `skillSets` (each listed set whole, exactly as `get_skill_set` returns it), `warnings` (a skill name two of its sets both hold, as `skill-shadowed`) and `source` with `sourceContentSha` and `definitionSha`. Each warning is `{message, severity, code, subject}`. A workflow that is not found comes back as `workflow: null` with a `reason`: `WORKFLOW_NOT_SERVED` (the manifest declares it and Publisher refuses it, and `message` is the refusal) or `WORKFLOW_NOT_DECLARED`. Pass `skills: "summary"` to get each skill file as `{relative_filepath, name, description, bytes}` without its text. A reply over 35,000 characters steps down: the summary view, then the instructions and each set's `name` and `digest`, then the workflow's `name` and `source`, with a message saying where to read the rest. **Adopt a workflow only when the user names it.** Nothing in `get_context` or the server instructions advertises one, and a skill file in a definition arrives as written, with frontmatter that can name tools or hooks (`allowed-tools`, `hooks`), so adopting one adds words to your session and widens nothing only when each `SKILL.md` is installed by the install rule: write only `name` and `description` from the entry's fields into the installed frontmatter, then the text after the file's own, and name any other key to the user. Unattended: `GET …/packages/{pkg}/workflows` and `…/workflows/{name}` (`?skills=summary`). The bundled `malloy-run-workflow` skill covers installing its skill sets and running its instructions, and `malloy-define-workflow` covers writing a definition. The format is in [packages.md](packages.md#skill-sets-and-workflows). Package agents and `get_agent` are gone: a package's `agents` key is no longer read, and neither is a root `skills/` directory unless a declared skill set is at or under it. The `agents` warning points at the migration, and the `skills/` warning names the one-line fix, `"skillSets": { "default": { "path": "skills" } }`.
- `get_skill_set`: with `scopes` alone, list the skill sets the package declares (`name`, `description` and `digest`); with `skill_set` too, fetch that set whole: each skill file as `{relative_filepath, file_contents}` (a `SKILL.md` entry also carries its `name` and `description`), the non-Markdown files of its skills in `assets` as `{relative_filepath, bytes, sha256}` without their contents, its own `warnings`, and `source`. `skills: "summary"` leaves out file text, and `skill_path` reads one file by its `<skill>/<file>` path with the same `source` pin; a binary file answers with a message and no contents. A set that is not found comes back as `skillSet: null` with a `reason`: `SKILL_SET_NOT_SERVED` or `SKILL_SET_NOT_DECLARED`. Unattended: `GET …/packages/{pkg}/skill-sets`, `…/skill-sets/{name}` and `…/skill-sets/{name}/skills/{path}`. A `SKILL.md` is served as written, byte for byte, so an installer writes only its `name` and `description` into the installed frontmatter and names any other key the file carried.

### Showing a report

- `list_reports`: the reports in one package (`environmentName`, `packageName`), each with its `path`, `layout` (`grid` or `linear`), `title` and `description`. The `path` is what `show_report` takes. A legacy `.malloynb` is listed too, as `linear`, and `show_report` draws it, each code cell run through `report_api` as a query on the notebook's path. `execute_query` refuses a `.malloynb` path: to run a query yourself, use `execute_query` on the `model_path` `get_context` returns for the sources it reads, which is `index.malloy` when the package has one, and declare in your query text any source its cells derive from those.
- `show_report`: show one report to the user. Takes `environmentName`, `packageName`, `path` from `list_reports`, and optional starting `givens` (`{"CATEGORY": "Outerwear"}`) that beat the report's own. Its tool definition names an [MCP Apps](https://github.com/modelcontextprotocol/ext-apps) panel (`_meta.ui.resourceUri` = `ui://publisher/report.html`), so a host that supports the extension, Claude Desktop and claude.ai among them, draws the report in the conversation: its tiles and charts, its filter controls, the click menu, and a drill to another report, which opens in the same panel with Back to return. The text result names the report, its tiles and filters, and its address in the Publisher Console, so a client that draws no panel, Claude Code among them, still has something to open. Use it to show a report, not to answer a question: for numbers, run `execute_query`.
- `report_api`: the panel's way back to the server. Marked app-only (`visibility: ["app"]`), so a host that supports MCP Apps calls it for the panel and does not offer it to the model; a host that does not lists it like any tool, and its description says not to call it. It answers four reads, the same ones the Console's report page makes: the theme, the report listing, one report, and a query. Each runs through the controller its REST route calls, so `#(authorize)`, `#(access_filter)`, givens, the query-slot pool and the access record apply exactly as they do to `POST …/models/{path}/query`, with the MCP request's caller header. Its status read always answers `modelPage: "viewer"`, so the panel offers no Explorer, on a `.malloynb`'s cells either.

The panel is a few hundred bytes of HTML. Its script and stylesheet, `/mcp-app/report.js` and `/mcp-app/report.css`, load from the REST server, which the resource declares as its only resource domain; no data comes from there. Set [`PUBLISHER_MCP_APP_ORIGIN`](configuration.md) to the address a host's browser reaches the REST server at, when that is not `http://localhost:{port}`, such as behind a gateway. The host's browser loads those two files with no credentials, so a gateway that authenticates every path leaves the panel blank. Let only `/mcp-app/*` through without authentication. Keep every other path on that origin behind the gateway: the REST API is unauthenticated and includes writes, so exposing the whole origin to make the panel work exposes all of it. Charts render under a host CSP that refuses `eval`, through Vega's interpreter; scatter charts and maps do not yet (the renderer's map and scatter plugins compile their expressions), and show an error card in the panel while the Console draws them.

### Skills as MCP prompts

The server also serves the bundled agent [skills](../skills/) as MCP prompts, one per skill (its `SKILL.md` body); the files beside it are read with `get_skill`. A host that ingests MCP but does not read skill files from disk (for example Codex, ChatGPT, or Cursor) can pull the same guidance through this channel. MCP prompts are on-demand: a client lists them and the user or host selects one, so guidance that is always-on for skill-aware hosts becomes opt-in here. For authoring or contributing skills, see [docs/agent-skills](agent-skills/).

MCP also defines resources (for example links to a data dictionary). These are a newer part of the standard and many clients do not use them yet; a tool like the MCP Inspector lets you explore them.

The server does not require authentication, and `execute_query` runs Malloy against the databases your models connect to, so anyone who can reach this port can read that data. The surface is not read-only either: `reload_package` mutates server state, recompiling a watched package from its files, and a package an earlier release installed from a location is re-fetched, overwriting on-disk edits. The same effects are already reachable through the equivalent REST endpoints, so this is a reason to gate the deployment rather than a reason to avoid the tools. The MCP port binds `127.0.0.1` by default, so it is not exposed on your network unless you widen it with `PUBLISHER_MCP_HOST=0.0.0.0` (or a `PUBLISHER_HOST` that is not loopback). Widening it is opt-in for a reason: MCP tools take `environmentName` and `packageName` as ordinary arguments and the discovery tools treat them as optional, so a caller who reaches the endpoint can enumerate every loaded environment. Put an authenticating gateway in front before exposing it more widely, and keep a worker reachable by more than one tenant off MCP entirely.

## Connecting a client

These examples assume Publisher is already running (`npx @malloy-publisher/server --port 4000` needs only Node.js on your PATH). See the [README](https://github.com/malloydata/publisher) for install and run options.

### Over HTTP

For Claude Code you may not have to write anything: in a directory that has no `.mcp.json`, the server usually writes one itself naming the port it bound. It skips several cases, including git working trees and your home directory; the full list is in [configuration.md](configuration.md#the-mcpjson-the-server-writes), and the startup log says which one applied, unless you turned the feature off, which is silent. Everything below is for the other clients, and for the cases where it does not write one.

Clients such as Cursor and VS Code connect straight to the HTTP endpoint. The exact config shape varies by client (key names differ, for example VS Code uses `servers` rather than `mcpServers`), but each entry points an MCP server at a URL:

```json
{
  "mcpServers": {
    "malloy": { "type": "http", "url": "http://localhost:4040/mcp" }
  }
}
```

Add or drop the `"type": "http"` field to match your client. Clients that speak only stdio (for example older Claude Desktop builds) connect through `mcp-remote`, below.

If a client cannot reach `localhost:4040`, another local process may be holding that loopback port (some editor and MCP extensions bind it). Move Publisher's MCP server to another port with `--mcp-port`, or point the client at the machine's network address. Note that a client which _can_ reach the port is not proof it reached Publisher: if the wrong process holds it, the client connects to that instead. `get_context` names the environment and packages it is actually talking to, which is the quickest way to tell.

### One package: the package URL

`http://localhost:4040/mcp/environments/{environmentName}/packages/{packageName}` serves one package. A client connected there sees only that package: tools/list, the instructions it is sent on connect, and every tool's answer are narrowed to it.

On a package URL, one rule holds for every argument that names a package: left out, it means the URL's package; present, it must name it.

- `get_context` with no `scopes` answers for the URL's package. `scopes` naming another package, or an `environment` other than the URL's, is refused.
- `get_skill` with no `scopes` lists the guides in force for the URL's package, its own `default` set included, rather than the built-in set alone.
- `execute_query`, `compile_model`, `reload_package`, `list_reports`, `show_report` and `report_api` refuse a call whose `environmentName` and `packageName` name another package.
- `get_skill`, `get_workflow` and `get_skill_set` refuse `scopes` naming another package.
- `list_packages` and `get_status` report only the URL's package.
- `search_malloy_docs` is unchanged, since it reads no package.
- `search_database_schema` is not offered. It lists a connection's tables, which belong to no one package.

A refusal is an error answer whose `reason` is `PACKAGE_OUT_OF_SCOPE`. Branch on the `reason`: the message, which names both packages, may change. A refused call is counted and logged like any other error answer, and a refused `execute_query` writes its [access record](access-record.md), as `bad_request`, naming the package the call asked for.

The names in the URL are not checked when a client connects. On a URL naming a package the server does not serve, `list_packages` and `get_status` answer `Resource not found: package '…' in environment '…'`, and a call naming that package answers the tool's own not-found error. A package on its first load is not answered as not found: `get_status` names it in its environment's `loading`, and `list_packages` lists it once it has published. There is no version in the path, so the URL serves the package's latest version; `/versions/{versionId}` is the slot a pinned version would take.

**It narrows the package, not the tools.** `compile_model` and `reload_package` are still served, so an agent on a package URL can recompile its package mid-run. An eval harness that keeps those tools from its answering agent (the `eval-loop` skill's `run_baseline.py` denies `reload_package` to the answerer) still needs its allowlist here.

**It is not access control, and it isolates only when it is the agent's only route.** The same server answers `/mcp`, which sees every package, and the REST API on port 4000 serves everything. A package URL keeps an agent in one package only when that connection is the only way the agent can reach the server. So an eval's truth package still goes on a second server the answering agent cannot reach, as [`examples/storefront-tour-truth`](../examples/storefront-tour-truth/README.md) says; a package URL does not replace that.

The `.mcp.json` the server writes names `/mcp`; to use a package URL, point the client at it yourself.

A client that supports the [MCP Skills extension](https://skills.extensions.modelcontextprotocol.io/specification/beta/skills) can discover the package's default guides on its package URL, then open a guide and its supporting text files when needed. For example, a library package can advertise a guide called `loan-rules` so the client can find its renewal rules even if the question never mentions loans. The client can see what guidance is available without putting every guide into the conversation. The existing `get_skill` tool also works for clients without the extension and for selecting a package on `/mcp`.

Guides must meet the [Agent Skills format](https://agentskills.io/specification) to appear in the extension. Guides that use older Publisher naming rules remain available through `get_skill`.

### With a stdio-only client through mcp-remote

Some clients (for example older Claude Desktop builds) speak only stdio MCP, not HTTP. Bridge them to the HTTP endpoint with [`mcp-remote`](https://www.npmjs.com/package/mcp-remote), which needs no extra script. In the client's MCP config (for Claude Desktop, Settings > Developer > Edit Config) add:

```json
{
  "mcpServers": {
    "malloy": {
      "command": "npx",
      "args": ["-y", "mcp-remote", "http://localhost:4040/mcp", "--allow-http"]
    }
  }
}
```

`--allow-http` is required because the endpoint is plain HTTP on localhost. Save the config and start a conversation; the agent discovers your models through the tools and answers questions about them.

Example prompts against the bundled samples:

- "Use Malloy to explore the storefront sales data and chart revenue by category."
- "Use Malloy to find the top products and top brands in the storefront package."
- "Use Malloy to break down storefront sales by customer state."

## Unattended and one-shot agents: the REST loop

When no user can reconnect your MCP client, use the REST API on port 4000: there it is the supported interface, not a fallback. This is your situation whenever you started the server yourself mid-session (an MCP client's tool list is fixed when it connects, so the Malloy tools never appear) or you run one-shot in a cloud sandbox or CI job. Discovery, query, compile, and reload are all reachable over REST. Two conveniences stay MCP-side: `search_malloy_docs` (its docs-search index lives inside the MCP server; for Malloy syntax read the bundled [`skills/`](../skills/) markdown or [docs.malloydata.dev](https://docs.malloydata.dev) instead) and `get_context`'s plain-English relevance ranking (over REST, ground from the model metadata as in step 3 below). This API is unauthenticated and the REST port binds `0.0.0.0` by default; keep it on localhost (`--host 127.0.0.1`) in a sandbox. The examples below use port 4000, but the real port is whatever `--port` or `PUBLISHER_PORT` the server was started with; `/api/v0/status` answering is the confirmation you found it.

Two references are available without cloning anything. The running server serves its complete OpenAPI spec at `http://localhost:4000/api-doc.yaml`, dependable even offline (see [api-overview.md](api-overview.md#live-api-explorer) for why the Swagger UI page can come up blank in a sandbox while the YAML never does). And every file in this repo resolves at `https://raw.githubusercontent.com/malloydata/publisher/main/<path>`, starting with [AGENTS.md](https://raw.githubusercontent.com/malloydata/publisher/main/AGENTS.md).

The loop:

```bash
API=http://localhost:4000/api/v0

# 1. Wait for the server, then check what failed to load (absent when clean)
curl -s $API/status | jq .operationalState        # repeat until "serving"
curl -s $API/status | jq .loadErrors

# 2. Discover: environments, then packages, then models
curl -s $API/environments | jq '.[].name'                                  # bundled env: "examples"
curl -s $API/environments/examples/packages | jq '.[].name'
curl -s $API/environments/examples/packages/storefront/models | jq '.[].path'

# 3. Ground: a model's sources, views, named queries, and givens are what you can run
curl -s $API/environments/examples/packages/storefront/models/storefront.malloy \
  | jq '{sources: [.sources[]? | {name, views: [.views[]?.name]}], queries: [.queries[]?.name]}'

# 4. Run a named view...
curl -s -X POST $API/environments/examples/packages/storefront/models/storefront.malloy/query \
  -H 'content-type: application/json' \
  -d '{"sourceName":"order_items","queryName":"by_category","compactJson":true}' | jq -r .result

# ...or ad-hoc Malloy
curl -s -X POST $API/environments/examples/packages/storefront/models/storefront.malloy/query \
  -H 'content-type: application/json' \
  -d '{"query":"run: order_items -> by_category","compactJson":true}' | jq -r .result
```

The query body takes one of two shapes: `query` alone (ad-hoc Malloy), or `queryName` without `query` (a named view when `sourceName` is set, a model-level named query when it is not); anything else is a 400. Parse the `result` string; `"compactJson": true` makes it plain row objects, and `givens` rides on either shape ([givens.md](givens.md)). The full statement of the rules is in [api-overview.md](api-overview.md#query-request-shapes).

Authoring works without MCP too:

- `POST …/models/{path}/compile` with `{"source": "…"}` returns `{"status": "success" | "error", "problems": […]}` without running anything, plus the generated `sql` when the body sets `"includeSql": true`. The `sql` is made only from the query as governance admitted it: in a package that serves no model yet there is nothing to govern it with, so it is withheld and the problems carry a warning with code `compile-sql-withheld`. The body also takes `"scope"` (`"append"` default / `"file"` / `"package"`), with the same meanings as the MCP tool's parameter above — `"file"` is the one that validates an edit, and `"package"` (where `source` is optional) is the whole-package dry-run. The wire shape differs from MCP: each REST problem carries `severity`, `message`, `code`, `model` (the package-relative file it points at), and a position nested at `at.range.start/end.{line, character}` (the MCP tool flattens these to `line`/`character`). Positions are 0-based; at `"append"` they count the model's own lines first, since your source is appended to it, and `at.url` names a temporary compile-check overlay rather than the file itself.
- After editing the files of a package in a watched environment (`--watch-env`), `GET …/packages/{pkg}?reload=true` recompiles it, the REST form of `reload_package`. A successful reload returns the package metadata with `reloadMode`, the same `mode` `reload_package` reports: `recompiled`, `reinstalled` (fetched again from its location, over any edit) or `unchanged` (a published version, so the edit was not applied); re-fetch the model to confirm the edit took. A reload that fails to compile answers `424` with the compile errors. A reload that compiles but that a load check refuses answers `400` with the reason: an invalid annotation, or a field outside a source's `#(carries)` ([classification.md](classification.md)). Either way the files are left alone and the previous model keeps serving. A reload also reads the columns of the tables the package reads from the warehouse again, which the recompile watch mode runs on a save does not. Every other package published from a location is a published version (its metadata carries a `versionId`), which is immutable: the reload checks its inputs for drift ([inputs.md](inputs.md)) and returns it unchanged, so an edit to it ships as a new version (bump `version` in `publisher.json`, publish again).
  - **Spell the value `true` or `false`.** `?reload=1`, `?reload=yes`, `?reload=TRUE` and a repeated `?reload=true&reload=1` answer `400` quoting the value back. Older servers read each of them as `false` and answered `200` without recompiling, which is the same silent no-op as reloading the collection. `dryRun` follows the same rule.
  - **The package name is not optional.** `GET …/packages?reload=true` — the collection, with no package name — cannot reload anything, because reload is per-package. It used to answer `200` with the package list, which reads as a reload that worked; it now answers `400` naming the per-package route. If you are on an older server and a reload seems to succeed while your edit never takes effect, check that the path has the package name in it.

- `GET …/packages/{pkg}/reports` lists every report in the package (a `.malloy` file with an `## artifact` tag, wherever it lives), each with its `path` and `layout` (`grid` or `linear`), and `GET …/packages/{pkg}/reports/{path}` returns one report's manifest. Each tile has a `kind`: `query` tiles carry a `query` expression to run through the model query endpoint against the report's own path, `text` tiles carry `markdown` and a `name` and no `query`. Skip the `text` tiles when running queries. The `…/dashboards` and `…/notebooks` routes are removed. To write one, `PUT …/models/{path}` creates a report at any new path (put it at the package root unless asked otherwise) and replaces only a file the package already serves as a report; [reports.md](reports.md#the-write-path) has the rule.

If an MCP call ever comes back as a bare `"Unknown error"` with no diagnostic, that is not what a compile failure looks like on a current server: `compile_model` and `reload_package` both state their diagnostics in plain text, with line and character positions. A bare `"Unknown error"` means the server predates that (before `@malloy-publisher/server` 0.0.233). Reach the same diagnostic over REST with `GET …/packages/{pkg}?reload=true` — with the package name — and upgrade: `npx` resolves through a shared cache that can serve a stale build, so pin `@latest` (`npx @malloy-publisher/server@latest`) rather than trusting the cached copy.

### Serving your own data

A package is a directory with a `publisher.json` and a `.malloy` model ([packages.md](packages.md) is the format reference). Put a config next to it ([configuration.md](configuration.md#bring-your-own-config) is the config reference) and start the server on that:

```
my-data/
  publisher.config.json
  sales/
    publisher.json
    sales.malloy
    data/sales.csv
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

```bash
npx @malloy-publisher/server --port 4000 \
  --config /absolute/path/to/my-data/publisher.config.json --watch-env local
```

`--config` boots only your environment, so there is no example download to wait for, and `--watch-env local` serves the package from its directory, where it is, so a saved model edit recompiles on its own. A save that fails to compile is skipped, and the package keeps serving what it compiled last, so re-check `/status` after each save: the package comes back as a `loadErrors` entry with `stale: true` and the compile error until a save compiles. Compile-check first anyway; it is faster feedback. `GET /api/v0/status` names the watched environment as `watchedEnvironment`, absent when nothing is watched. Then poll `/status` and query as above.

On a server that is already running, publish the package instead: `POST /api/v0/environments/{env}/packages` with `{"name": "sales", "location": "/absolute/path/to/sales"}`. That publishes an immutable version, numbered by the `version` in the package's `publisher.json` (a request with none is refused with 400; a scaffolded package starts at `0.1.0`). A published version never changes: `?reload=true` returns it as it is, so to ship an edit, bump `version` and publish again, and the new version becomes `latest`. Iterate on a model with watch mode, above, and publish when it is right. See [package-versions.md](package-versions.md). Either way, re-check `loadErrors` after the package appears; `serving` alone does not mean it loaded.

### Traps worth knowing

- Verifying a data app in a headless browser: wait on `load` plus a content selector, never `networkidle`. The page's `publisher.js` holds the live-reload SSE stream open, so network idle never arrives. See [html-data-apps.md](html-data-apps.md#live-reload).
- Do not run two first-run `npx @malloy-publisher/server` commands concurrently: they can race in the shared npx cache and corrupt the install. See [deployment.md](deployment.md#run-with-npx).
- The bundled skills are plain markdown under [`skills/`](../skills/) and read fine without MCP; `malloy-modeling` is the authoring guide.

## Troubleshooting

Connection errors:

- Confirm the server is running and listening on port 4040.
- Check the URL or file path in your client configuration.
- For `mcp-remote`, confirm Node.js is installed and on your PATH.
- If `localhost:4040` does not respond but the machine's network address does, another local process is holding the loopback port (some editor and MCP extensions bind it). See the HTTP section above.

Model or query errors:

- Confirm your model files are under the directory you pointed the server at.
- Check the model syntax.

Claude Desktop keeps its own MCP log under Developer > Open MCP Log file, and `mcp-remote` prints connection errors to the client's MCP log.

## Further reading

- [Publisher README](https://github.com/malloydata/publisher): build and run instructions and the product overview.
- [configuration.md](configuration.md): the full environment-variable and CLI-flag reference (including `PUBLISHER_MCP_PORT`).
- [docs/agent-skills](agent-skills/): the agent skills and how to author them.
- [givens.md](givens.md): runtime parameters.
