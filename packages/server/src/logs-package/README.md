# logs-package

## Purpose

The Malloy package the server bundles into its built-in `logs` environment.
It models the server's own event log, the queries it answered, the MCP tool
calls it took and the materialization builds it ran, and ships a small HTML
data app, "What this server did", over that model.

It holds no TypeScript and does not write any events. Emitting events, the
DuckDB logs store, retention and mounting this package all live in
[`service/logs/`](../service/logs/README.md). The user-facing contract is
[local-state.md, The logs store](../../../../docs/local-state.md#the-logs-store).

## Interface

- [`publisher.json`](publisher.json): the package `logs`, version `1.0.0`.
- [`logs.malloy`](logs.malloy): four sources over the `logs` connection,
  each a `server.*` table of the logs store:
   - `tool_calls` (`server.tool_call`): views `by_tool`, `by_outcome`,
     `recent`, `call_list`, `call_detail`, `slowest`.
   - `queries` (`server.query`): joins `tool_call` on `span_id`; views
     `latency_by_source`, `by_day`, `slowest_shapes`, `served_from_mix`,
     `errors`, `for_call`, `recent`.
   - `builds` (`server.build`): views `by_source`, `failures`.
   - `build_runs` (`server.build_run`): view `by_outcome`.
- [`public/`](public/): the data app, served like any package's `public/`
  directory by `routes/data_apps.ts`.
  [`index.html`](public/index.html) loads `/sdk/publisher.js` (from
  [`runtime/`](../runtime/README.md)) and [`app.js`](public/app.js), which
  configures the app's pages: Calls, Summary, About, and a page per tool
  call. [`public/kit/`](public/kit/kit.js) is the data app kit it is
  built on: a verbatim copy of the `malloy-html-data-apps` skill's
  `assets/data-app/kit/`, which
  `skills/malloy-html-data-apps/scripts/kit_copy_test.py` keeps identical.
  Edit the skill's copy and copy it over, never this one; that is also why
  the kit has no README of its own.

Who serves it: `BUILTIN_PACKAGES` in `service/logs/builtin_environment.ts`
names this directory (`bundledPackageDirectory("logs-package")`), mounted
when `logs.package.enabled` is on. `build.ts` copies the directory to
`dist/logs-package`, so the bundled server finds it beside `dist/server.mjs`.

## Domain model

It owns no TypeScript types. Its model is the logs store's tables: every row
carries `event_id`, `recorded_at`, `trace_id`, `span_id`, `server_id` and
`origin`. A query run by an MCP tool call shares the call's `span_id`, which
is how `queries` joins `tool_calls`. The column set is defined in
`service/logs/tables.ts`, not here.

## Architecture

A read-only package: the app only runs views `logs.malloy` names, through
`Publisher.query` on the page. The environment it lives in refuses API
writes. ESLint counts `logs-package/` as an adapter (rule R16 in
`eslint.config.mjs`).

Dependencies in: the `logs` DuckDB connection that
`service/logs/builtin_environment.ts` gives the environment, and the
`/sdk/publisher.js` runtime. Dependencies out: none; nothing imports it as
code.

## Where to start reading

1. [`logs.malloy`](logs.malloy): the header comment, then the four sources.
2. [`public/app.js`](public/app.js): the app's config and pages.
3. `service/logs/builtin_environment.ts`: how the package is mounted.
