# compile

## Purpose

`/compile`: compile caller-submitted Malloy text against a package and return
diagnostics, without running a query. It serves the REST compile route and the
MCP `compile_model` tool. It handles the three scopes (`append`, `file`,
`package`), `## artifact` documents submitted at `append`, the request's
`files` overlay, and the bounds and refusals placed on caller text.

Apart from that, [`saves/`](./saves/README.md) keeps compiled models on disk,
and the server answers the versions it holds from them.

It does not load or serve packages (`service/package/`), decide authorization
(`service/governance/`), or run queries (`service/query/`). It calls those.
Nor does it judge whether a stored table still serves a source
([`docs/design/bindings.md`](../../../../../docs/design/bindings.md)).
The user-facing description of the scopes is in
[`AGENTS.md`](../../../../../AGENTS.md) and
[`docs/reports.md`](../../../../../docs/reports.md) for documents.

## Interface

**Public files:** `compile_source.ts`, `saves/copy_reports.ts`, `saves/kept_versions.ts`,
`saves/make_once.ts`, `saves/models_in_memory.ts`, `saves/save_store.ts`, `saves/version_capture.ts`, `saves/version_file.ts`, `saves/version_maker.ts`,
`saves/version_reads.ts`, `saves/version_record.ts`, `saves/version_to_list.ts`,
`saves/version_to_serve.ts` and `saves/whole_saves.ts`.

- [`compile_source.ts`](./compile_source.ts): `compileSource(host, …)`,
  `CompileSourceHost`, `CompileSourceResult`, `CompileScope` /
  `COMPILE_SCOPES`, `TaggedLogMessage`. Called by
  `service/environment/environment.ts` (`Environment.compileSource`), which
  is the host. `controller/compile.controller.ts` and
  `controller/report.controller.ts` call the environment; the MCP
  `compile_model` tool calls the compile controller.
- [`request_overlay.ts`](./request_overlay.ts): `parseOverlayFiles`,
  `overlayByUrl`, `overlaidText`, `isOverlayRoute`, `OverlayFile`. Used by
  `controller/compile.controller.ts`, `routes/main_app.ts` and
  `service/environment/environment.ts`.
- [`annotation_size.ts`](./annotation_size.ts):
  `assertAnnotationsWithinLimits`, `annotationLimitProblem` and the limits.
  Also used for queries (`usecases/query.ts`) and report writes
  (`controller/report.controller.ts`).
- [`compile_restriction.ts`](./compile_restriction.ts):
  `assertNoRestrictedConstructs`, `assertNoRenderTags`, `renderTagRefusal`,
  `restrictedRejections`, `onlyParseFailures`, `exceedsDocumentBudget`. Also
  used by `service/package/model.ts`.
- [`compile_document.ts`](./compile_document.ts): `compileDocument`,
  `blankSpans`, `DocumentGates`, `CompiledDocument`. Its types are used by
  `controller/compile.controller.ts`.

[`module_public.mjs`](../../../module_public.mjs) declares only
`compile_source` public. The other outside imports above are entries in its
`MODULE_PUBLIC_ALLOWLIST`.

## Domain model

- **Scope** (`CompileScope`):
   - `append` (default): the text is appended to the target model and
     compiled against its published surface. Of a published version the model is
     the one it serves, so no database is asked for a schema.
   - `file`: the text replaces the target file for this check.
   - `package`: a dry run of every file as saved, optionally with the target
     file replaced, in a package load worker.
- **Result** (`CompileSourceResult`): `problems` (each a `TaggedLogMessage`
  with its package-relative `model`), optional `sql`, optional `document`, and
  at `package` scope a `materializationSummary`.
- **Overlay** (`OverlayFile`: `path`, `content`): files read in place of, or
  beside, the package's own for one request. Nothing is written to disk.
  Overlay files are author content, so their gates apply as written.
- **Document** (`CompiledDocument`, `DocumentCell`): `append` text with a
  model-level `## artifact` tag. It is gated per cell and tile: a cell the
  caller may not read is blanked before compiling and returned `restricted`.

## Architecture

- `compileSource` runs under the package lock (`host.withPackageLock`). It
  opens one `CompileContext` (paths, virtual file, package, gate model,
  runtime) and branches by scope. `package` scope sends the load to the
  package load pool (`getPackageLoadPool().loadPackage`), so it compiles on a
  worker thread without touching the served model.
- Caller text is checked before it compiles:
   - annotation size bounds (`annotation_size.ts`);
   - Malloy's restricted mode at `append`, which refuses constructs such as
     `duckdb.sql("...")` and `connection.table(...)` that reach a connection
     at compile time (`compile_restriction.ts`);
   - render-tag refusals for an `append` document (`assertNoRenderTags`);
   - the authorize gate, run before the text compiles.
- A denial on a target the query boundary hides is answered as the boundary's
  404, so `/compile` cannot reveal that a hidden source exists.
- Imports:
   - `service/core/` (`query_text`, `identity`, `overlay_key`, annotations);
   - `service/governance/`, `service/model/`, `service/package/`,
     `service/query/query_execution`, `service/extracts/`,
     `service/materialization`, `service/reports/`;
   - `service/duckdb/package_sandbox_use`.
- Metrics: `publisher_compile_refusals_total` (`compile_source.ts`) and
  `publisher_request_overlay_total` (`request_overlay.ts`).
- No persistence of its own.

## Where to start reading

1. [`compile_source.ts`](./compile_source.ts): `compileSource` and
   `openCompileContext`, then `compileAppend`, `compileFile`,
   `compilePackageDryRun`
2. [`compile_restriction.ts`](./compile_restriction.ts)
3. [`compile_document.ts`](./compile_document.ts)
4. [`request_overlay.ts`](./request_overlay.ts)
