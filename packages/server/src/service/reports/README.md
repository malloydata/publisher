# reports

## Purpose

What makes a file a report, and what a report says. A report is a `.malloy`
file whose model-level `## artifact` tag parses, laid out as `grid` or
`linear` ([`docs/reports.md`](../../../../../docs/reports.md),
[`docs/reports-design.md`](../../../../../docs/reports-design.md)). This
directory holds the one rule for that, the manifest the REST surface serves,
the lints, and the reader for legacy `.malloynb` notebooks. Discovery, the
lint, the compile check and the write path all read the rule from here, so
none of them can disagree about a file.

It does not discover a package's reports or hold them
(`service/package/package.ts`), answer the report routes or run the write
path (`controller/report.controller.ts`), compile a report document for
`/compile` (`service/compile/compile_document.ts`), or run a tile's query
(the ordinary query path, `service/query/`).

## Interface

**Public files:** every file (an open library).

`service/reports` is an open library in
[`module_public.mjs`](../../../module_public.mjs).

- [`report.ts`](./report.ts): `readReportTag` and `readReportTagOfText` (the
  one reader of the tag), `isReportEligiblePath`, `reportWritePathProblem`,
  `carriesArtifactTag`, `reportName`. Read by `service/package/`,
  `service/compile/`, `service/environment/environment.ts`,
  `model/model_policy.ts`, the load worker and `controller/report.controller.ts`.
- [`report_manifest.ts`](./report_manifest.ts): `readReportModelFacts` and
  `buildReportManifest` (the served manifest), `lintReport`,
  `lintUndiscoveredReport`, `lintDrillTargets`, `lintSelfDrills`,
  `lintGivenTags`, `compileTileGivens`. Read by `service/package/`,
  `service/compile/compile_document.ts` and `usecases/run_model_query.ts`.
- [`notebook_lint.ts`](./notebook_lint.ts): `lintNotebookText`, findings read
  off Malloy's parse step, so a file that does not compile still gets the fix
  for the mistake behind its error. Read by `service/package/package.ts` and
  `service/compile/`.
- [`notebook.ts`](./notebook.ts): `parseNotebookText`, `readNotebookCells`,
  `readMarkdownBlocks` and the `## artifact` note helpers. Read by
  `service/package/`, `service/compile/compile_document.ts`,
  `governance/given.ts` and `model/model_notebook_cell.ts`.
- [`report_metrics.ts`](./report_metrics.ts): discovery, lint, read-route and
  write-outcome telemetry. Read by `service/package/package.ts`,
  `controller/report.controller.ts` and `routes/api.ts`.

## Domain model

- `ReportTag` ([`report.ts`](./report.ts)): what a file's tag makes it, one
  of `none`, `unparsed`, `kind-removed` (sets the retired `kind=`),
  `cells-removed` (a linear tag with no `tiles`, the retired cell form) or
  `report` with its `ReportLayout` (`grid` or `linear`). The layout is
  `layout=` if set; else `grid` when the tag lists `tiles` or a model-level
  `dashboard` tag is present; else `linear`. A file under `public/` or the
  package's root `index.malloy` is never a report.
- `ServedReportManifest` ([`report_manifest.ts`](./report_manifest.ts)): the
  name (a display label), layout, title, tiles, grid columns, starting givens,
  `autorun`, `entryFile` (the identity) and the control row's givens.
- `ReportTileSpec`: a query tile (`ReportQueryTileSpec`, with its expression
  and placement) or a text tile (`ReportTextTileSpec`, a named markdown
  block).
- `ReportLintFinding` and `NotebookLintFinding`, with their code lists
  (`REPORT_LINT_CODES`, `REPORT_TEXT_LINT_CODES`).
- `NotebookReadResult`: a legacy notebook's cells, read all-or-nothing. The
  cells are a view, never a source to write the file back from.

## Architecture

Pure functions over a file's text, its parse, or its compiled notes. The only
async entry is `compileTileGivens`, which compiles each tile against a
materializer it is handed and never runs one. No locks, no persistence; the
metrics instruments are created lazily in module state.

The manifest grammar is ported from Malloyyo's; where Publisher diverges is in
[`docs/malloyyo-dashboards-design.md`](../../../../../docs/malloyyo-dashboards-design.md).
The `## artifact` detection matches the SDK's `artifactTag`;
[`artifact_tag_parity.spec.ts`](./artifact_tag_parity.spec.ts) holds the two
to the tag parser.

Dependencies in: `@malloydata/malloy` (the parser and translator),
`service/core/annotations/` (`annotation_reader`, `annotations`, `motly`),
`governance/gate.ts` and `governance/given.ts` (tile givens), and the
telemetry modules.

Dependencies out: listed per file above. It sits in the model layer because
`governance/given.ts` and `model/model_policy.ts` read it
([`docs/design/server-structure.md`](../../../../../docs/design/server-structure.md)).

## Where to start reading

1. [`report.ts`](./report.ts): what a report is.
2. [`report_manifest.ts`](./report_manifest.ts): facts, manifest, lints.
3. [`notebook_lint.ts`](./notebook_lint.ts): the text lint.
4. [`notebook.ts`](./notebook.ts): the parse helpers and the legacy reader.
