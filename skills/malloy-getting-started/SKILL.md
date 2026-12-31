---
name: malloy-getting-started
description: First steps for using a Malloy Publisher deployment through its MCP tools. Use when connecting to Publisher for the first time, when you do not yet know the available environments, packages, or models, or when a user asks what data they can explore. Also use for "malloy help" or which Malloy skill to read. Covers verifying the server, discovering data with get_context, and running a first grounded query.
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Getting started with Malloy Publisher

Goal: go from "connected" to a correct, grounded answer without guessing any names.

If you are reading this from a URL and have a shell, run `npx -y @malloy-publisher/skills@latest install` to put every Malloy skill on disk, `reference/` files included, so the skills named below are there when you need them. It needs no server. Keep the `@latest`: without it npx may reuse an old cached copy. If it cannot tell which agent you are, it says so; name one (`install claude` or `install agents`).

## 0. Confirm the tools are reachable

At minimum you need `get_context`, `list_packages`, `execute_query`, and `search_malloy_docs`. Authoring a model also needs `compile_model` and `reload_package` (see section 4); an older Publisher may not serve those two.

If none of the tools are there, either the server is not running or your client connected before it was. Start the server (`npx @malloy-publisher/server --port 4000`, or `bun run build && bun run start` from a clone) and wait until `curl -s http://localhost:4000/api/v0/status` reports `operationalState: serving`. If the point is to author models against a local package, add `--watch-env <env>`: without it Publisher copies local packages at boot and serves the copies, so saved edits are never read. If you start it yourself, start it in the background (or with the workspace's `npm start` in a separate terminal) so it outlives your session, and leave the command in a script the user can rerun: a server started in the foreground of a one-shot session stops when the session ends, and the next agent finds nothing listening. Then confirm with `list_packages` that it serves the package you are working on. Port 4000 is the default for every local Publisher, so a status check can be answered by a different server the user already has running.

If there is no Publisher workspace here at all, and the user wants to work with data of their own rather than the bundled examples, `npm create @malloy-publisher/malloy-package@latest <name>` scaffolds one: the package and a starter model, registered so the server actually serves it, plus the start script, the MCP config and these skills. Keep the `@latest` when you type it: `npm create` resolves through npm's npx cache and an unversioned name is satisfied by any copy already there, so on a machine that has scaffolded before npm never asks the registry and you get an old scaffolder pinning an old server, with nothing to say so. Run bare, it comes with a small sample dataset, so there is something to query straight away. In a fresh directory `npm start` then runs the pinned server against the package in watch mode, with simulated materialization on (each materialized source is planned and its build simulated, rows are answered live, no table is written, and a materialization write answers 409 `SIMULATION_ACTIVE`; `npm start -- --no-materialize-simulate` turns it off); if the directory already had a `package.json` the scaffolder leaves it alone and adds no script, printing the equivalent `npx` command to use instead. Where you run it matters: only the package lands in `<name>/`, and the workspace files, the agent instructions and the MCP config among them, are written to the current directory. Run it here if this directory is empty or is meant to become the workspace. If it already holds other work, scaffold into a new directory instead (`mkdir my-data && cd my-data`), because agent config is discovered by walking up, so writing those files here changes what every session beneath this directory inherits. Seed the starter model from a local file with `npm create @malloy-publisher/malloy-package@latest <name> -- --data <path/to/their-file.csv>` (CSV, Parquet, or Excel `.xlsx`), keeping the `--`, which is how `npm create` passes options through. That path is relative to wherever you run the command, so if you scaffolded into a new directory it has to reach back out to their file; the scaffolder copies it into the package and leaves the original alone. A seeded package starts smaller than the sample one, since the scaffolder does not read their columns: expect a row count and an overview, and build the model from there. A package is just Malloy, so it can instead query a database connection the config defines. Because it writes a `.mcp.json` that did not exist when the client connected, the user has to restart or reconnect once before these tools appear, and their client will ask them to approve the new project-scoped server the first time. That only works when the workspace is at the session's own root, so if you scaffolded into a new directory below that root, the user has to open a session there instead: a `.mcp.json` further down is never discovered.

If you started the server yourself in this session, the tools still will not appear: your tool list was fixed when you connected, and you cannot reconnect yourself. Tell the user the tools are missing for that reason and ask them to run `/mcp`, select `malloy`, and choose Reconnect. The panel offers `Authenticate` first and reports `Auth: not authenticated`; that is a red herring, the endpoint has no auth. Restarting Claude Code also works. Continue once the tools are there.

Two escape hatches worth knowing:

- **When the session cannot be relaunched from the workspace directory** (a project `.mcp.json` is only discovered by sessions that *start* in its directory), register the server at user scope so the directory stops mattering: `claude mcp add --transport http malloy http://localhost:4040/mcp -s user` (use the MCP port the server actually bound; its startup log prints it). Caveat: for sessions that do start in the workspace, the project `.mcp.json` shadows the user-scoped entry, so prefer the project file when it is discoverable.
- **Do not trust an existing `.mcp.json`'s URL blindly.** The file outlives the server that wrote it, and a boot that failed partway (for example, the REST port was taken) can leave it pointing at a dead port while a live server sits on another. If connecting fails or answers look wrong, confirm identity with `list_packages`, which names the environment and packages you are really talking to; that check works on every platform, which the port check does not (`lsof -iTCP:4040 -sTCP:LISTEN` on macOS and Linux, `netstat -ano | findstr :4040` on Windows).

When a user is present, do not route around it by calling the REST API with curl. It appears to work, so the user never learns their session is missing the tools, and you lose what they are for: grounded discovery instead of guessed names, `compile_model` instead of throwaway queries, and `reload_package` instead of a restart. Say the tools are missing and let the user fix it in five seconds. Running unattended, with nobody who can reconnect you, is different: there the REST API is the supported interface, not a workaround. Discovery, query, compile, and reload all have REST equivalents (`search_malloy_docs` and `get_context`'s plain-English ranking do not; read the bundled skills for syntax and ground from model metadata instead); the running server serves the full spec at `http://localhost:4000/api-doc.yaml`, and AGENTS.md carries the endpoint map.

## 0.5 Ask whether they also use the CLI or the VS Code extension

Publisher is often not the only thing reading the model. The Malloy CLI (`malloy-cli`) and the VS
Code extension compile the same files, and they do **not** get their connections from
`publisher.config.json` - they read `malloy-config.json`, found by walking up from the file being
compiled. So a package that Publisher serves correctly can fail to compile in the editor, on the
same machine, from the same files.

Ask before the user finds out the hard way:

> Are you also using the Malloy CLI or the VS Code extension on this package?

If yes, and the package reads **local data files**, it needs a `malloy-config.json`. Publisher
resolves a relative `duckdb.table('data/x.csv')` against the package root on its own, so nothing is
configured for it; the other two hosts resolve it against the DuckDB connection's
`workingDirectory`, which has to be set.

**Make that path absolute.** A relative `workingDirectory` is resolved against the process's current
directory, not the config file's directory and not the VS Code workspace root, so the same config
compiles from one directory and fails from another:

```json
// malloy-config.json, beside the model
{
  "connections": {
    "duckdb": {
      "is": "duckdb",
      "workingDirectory": "/abs/path/to/package",
      "securityPolicy": "none"
    }
  }
}
```

Point it at the directory the model's table paths are written relative to - the one holding `data/`.
Leave the model's own paths relative so Publisher still serves it; only the config carries the
absolute path. When this is wrong the editor reports `IO Error: No files found that match the
pattern "data/x.csv"` on the `source:` line, followed by a "not defined" error for every field of
that source; those are cascade, not real. The `malloy-gotchas-modeling` skill covers the mechanism
under § Relative Data-File Paths.

**Remote Credible connections are a different case.** With the Credible extension running and signed
in, the data is reached through a `publisher` proxy connection - the connection type that forwards
SQL to a remote Publisher dataplane, and the same type the CLI and the VS Code extensions use - and
the extension supplies it, so there is nothing to hand-write and no `workingDirectory` involved.
`workingDirectory` only ever matters for local files that DuckDB opens itself. Worth knowing: those
access tokens are user-scoped and short-lived, and nothing refreshes them mid-session, so queries
that start failing auth after a long session mean the token expired, not that the model broke. See
`docs/connections.md` § Publisher proxy connections.

## 1. Discover what exists (never guess names)

Two tools, in this order.

`list_packages` takes no arguments and returns every environment with its packages. That is where the environment and package names come from. It also shows how each package's last compile ended (`lastCompile`), so a package that does not compile is listed with the reason, and `lastReadFailure` while its last compile could not read the database (its error is in `get_status`, or, for a first publish, only in its answer).

`get_context` retrieves against one package. Give it a `search_targets` entry per concept the question needs, and a `scopes` entry naming the environment and package:

```json
{
  "search_targets": [
    {"target_type": "measure", "search_text": "total revenue"},
    {"target_type": "dimension", "search_text": "the product category"}
  ],
  "scopes": [{"environment": "examples", "package": "storefront"}]
}
```

**One call usually answers.** The response groups the fields that matched under the sources holding them, so there is no drill-down step: describe each field you need as its own target. A source in the results is not every field it holds, though. When a field you need is missing, a target is listed in `unresolved_targets`, or a warning says results were cut, call again with `source` in the scope and one target per missing concept. Two variations are worth knowing:

- Omit a target's `search_text` to enumerate that type instead of ranking it. A lone `{"target_type": "source"}` is the catalog browse, which returns a thin card per source (a one-line summary rather than the full doc) and pages with `offset` and `next_offset`. One source's field listing (field targets with no `search_text`, scoped to that source) pages with `entity_offset` and `next_entity_offset` instead; a field listing across the package does not page.
- Add `source` to the scope to narrow to one source, which is also how to read that source's full doc after a browse.

A search takes exactly one `scopes` entry, because retrieval is indexed per package. With no `search_targets`, `get_context` lists instead: no arguments lists the environments, `environment` lists that environment's packages, a package in `scopes` lists its sources, and a source lists its fields. A level with only one choice is entered, so on a server with one package a call with no arguments returns its sources.

Use the names it returns exactly. Do not invent environments, packages, sources, or fields. A field reached through a join is named by its full dotted path; pass it verbatim rather than rebuilding it. A member of a record column is also named by its dotted path (`delivery.city`), and is not a join. A member of a repeated record has `relationship: "many"`: grouping by it gives a group per element value, and the groups can add up to more than the total. An array of plain values is listed as `tags.each`, its values, also `many`.

## 2. Run the query

A retrieval response is a `sources` array. Each entry's `source_info.resource_id` carries `environment`, `package`, and `model_path`; pass them to `execute_query` as `environmentName`, `packageName`, and `modelPath`, plus either:

- a named view or query: pass its `name` as `queryName` (with the card's `resource_id.source` as `sourceName` for a view), or
- an ad-hoc query: pass Malloy code as `query`.

The result is JSON. Charts and reports defined in the package render in the Publisher UI at http://localhost:4000. To put a whole report in front of the user rather than answer from it, call `list_reports` for the package's report paths, then `show_report` with one: a host that supports MCP Apps (Claude Desktop, claude.ai) draws it in the conversation, and every client gets its Console address. Never call `report_api`; it is the panel's own tool.

## 3. When you need Malloy syntax

Use `search_malloy_docs` for language questions (filters, aggregates, joins, nesting, renderers).

If the data you want is in a connected database but not yet in any package, use `search_database_schema` instead of `get_context`: it walks a connection's schemas and tables and ranks them against a plain-English description, and hands back the `source:` line to start a model from. It returns metadata only, never a row value (names and types, plus, for one table named with `tableName`, native types, collations and stats such as the row count, never computed by counting rows), so to see what a column actually contains run `execute_query` against a model in a package that uses the same connection, with an ad-hoc query like `run: my_conn.table('sales.orders') -> { group_by: order_status }`. That tool needs an existing model to run against, so a table you have not modelled yet has none of its own.

## 4. What else you can do here

Answering questions is the start, not the whole surface. When the user asks what is possible, say so rather than offering queries alone. Switch skills for the deeper work:

- `malloy-modeling`: build or change a model. Validate the edit with `compile_model`, save it, then `reload_package` so the new sources and views run by name without restarting the server.
- `malloy-analysis`: explore a package and answer data questions.
- `malloy-html-data-apps`: build a data app, a hand-authored HTML page in the package's `public/` directory that Publisher serves, backed by the package's models and needing no build step.
- `malloy-review`: check Malloy for correctness.

No `.malloy` files in the workspace? The user can say "model my data" and `malloy-modeling` runs the whole workflow (discover, scope, define, build, review, curate). Check the Publisher MCP tools are configured first.

### Every skill, by what it is for

This is a catalogue of what exists, not of what is loaded. A host that installs one group (`analysis`, `modeling`, `eval` or `governance`) takes that group's skills alone, so a name below may not be installed. The names are plain text, not `skill:` references, for that reason.

- **Answering and presenting:** `malloy-analysis` (a data question, or open-ended exploration), `malloy-phrase-detection` (turn a question into search targets for `get_context`), `malloy-queries` (query syntax and compile errors), `malloy-charts` (chart choice, renderer tags, scale rules), `malloy-reports` (a saved report: a `.malloy` file with an `## artifact` tag at the package root, laid out as a grid, which is a dashboard, or linear, which is a notebook), `malloy-analysis-report` (combine queries you already ran into a report), `malloy-dashboards` and `malloy-notebooks` (the old names of `malloy-reports`, kept as pointers to it), `malloy-source-unreachable` (a source missing from discovery, or a query refused with a 404 or 403), `malloy-html-data-apps` (in-package HTML data apps: design, runtime, embedding).
- **Modeling, in order:** `malloy-modeling` (the driver), `malloy-discover` (silent data discovery, prior art), `malloy-define` (scope, source plan, field definitions), `malloy-model` (write and curate the `.malloy` files), `malloy-document` (`#(doc)` tags), `malloy-model-as-you-go` (grow the model from answered questions), `malloy-gotchas-modeling` (mistakes to avoid, and fixing compile errors in a model), `malloy-review` (review existing Malloy), `malloy-lookml-review`, `malloy-powerbi-review` and `malloy-excel-review` (prior-art adapters).
- **Serving a package:** `malloy-publish` (move a finished model into a served package), `malloy-materialization` (persist an expensive source, and tune what to persist and when), `malloy-define-workflow` (declare workflows in a package: instructions, skill sets, the default skills, migrating from agents), `malloy-run-workflow` (use a workflow a package declares, only when the user names it).
- **Learning Publisher end to end:** `intro-to-publisher` (a guided, hands-on tour of Publisher on FeederWatch bird counts, from a clone of the Publisher repo: build a data app, see how it's built, ask questions, decide who sees what, then evaluate and speed up the pre-built example).
- **Loading data in:** `dlt-sync` (build a dlt sync and check its output against a hosted sync runner's load rules, into a local DuckLake).
- **Checking a package against an access policy** (the `governance` group): `malloy-classify` (propose each field's data class from the policy and the values, for approval), `malloy-compliance-review` (turn the policy into a register of checks, run it against the served package, report and attest).
- **Evaluating a model** (the `eval` group, which neither `analysis` nor `modeling` includes): `eval-loop` (the loop), `eval-answer`, `eval-judge`, `eval-diagnose`, `eval-improve`, `eval-import`, `eval-report`, and `eval-transcript-review` (reviews how an agent behaved in chat transcripts, with no answer key).

## Contract

- Ground every query in `get_context` results. If a name is not in the results, do not use it.
- With an environment and package in hand, ask the question in one call: the matching sources come back with their fields nested. `list_packages` and the catalog browse are for finding a name you are missing, not steps to walk first.
- Confirm the environment and package before running a query.
