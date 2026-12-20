# Deprecated

The formats and manifest keys Publisher still reads but no longer wants
authored, each kept in one module so that removing it is deleting an entry or a
file here. Nothing in this directory is a domain concept of its own: it is the
compatibility edge of the **package** (a Copy, the `Package` class, in
[server-domain.md §6](../../../../../docs/design/server-domain.md#6-names)),
covering what a package directory may still contain. The public register of every
deprecation, with its replacement and removal release, is
[`docs/deprecations.md`](../../../../../docs/deprecations.md).

## The model

There are three deprecated things, and each one is read, warned about and counted.

- **The `.malloynb` notebook** (`malloynb.ts`). A file of `>>>markdown` and
  `>>>malloy` cells. It is still parsed and served (its code cells run through
  the query route) but never authored, because a `.malloy` report with an
  `## artifact` tag replaces it. The module owns the parse (`parseMalloynb`,
  with CRLF normalized first) and the bounded listing of refused cells
  (`listMalloynbCellFindings`). That listing gives at most `perNotebook` (10)
  cells per notebook and `perPackage` (50) per package, with the rest named in
  `malloynb-cells-unlisted` summaries, so a package full of legacy notebooks
  cannot flood its warnings.
- **Deprecated publisher.json keys** (`manifest_keys.ts`). `explores` and
  `queryableSources` still work. `agents` is no longer read. A root `skills/`
  directory that no declared skill set covers is no longer read either. The
  package-load worker reads which keys were _written_ off the raw manifest,
  because the resolved manifest always fills `explores` and `queryableSources`.
  The main thread counts them once per load or reload. `agents` and an unread
  `skills/` each raise a finding with a stable code
  (`package-agents-not-read`, `package-skills-dir-not-read`).
- **Deprecated in-model formats** (`lints.ts`). One `DeprecatedLint` per
  format: a `.malloynb` file (`deprecated-malloynb-notebook`) and a source
  that _declares_ `#(filter)` (inherited or imported filters are not
  reported, since the fix is in the declaring file). `deprecatedFormatWarnings`
  is spread into the package's warnings at one call site. It is computed per
  request. `recordDeprecatedFormatUsage` counts the same lints once per load,
  whether or not a warning is shown (`shown`), because the counter is the
  evidence for when to start warning.

`explores.ts` is the last piece. It is what `explores` contributes to the report
checks: the files it puts on the curated surface beside `index.malloy`, and
the wording of a refusal whose fix goes through a file it lists.

Every use lands in `publisher_deprecated_usage_total{feature}` through
`src/deprecations/deprecated_usage_metrics.ts`. The module holds no state and takes no lock.
Everything here is a pure function over a parsed manifest or the package's
compiled models.

## Map

| File               | Holds                                                                                              |
| ------------------ | -------------------------------------------------------------------------------------------------- |
| `malloynb.ts`      | The `.malloynb` format: path test, cell parse, refused-cell warning codes and the bounded listing  |
| `manifest_keys.ts` | Which deprecated publisher.json keys a manifest declares, their usage count, the not-read findings |
| `lints.ts`         | The deprecated-format package warnings (`.malloynb`, declared `#(filter)`) and their usage count   |
| `explores.ts`      | What `explores` adds to the report surface checks, and the refusal fix text it implies             |

## Seams

- **Depends on:** `constants.ts`, `deprecated_usage_metrics.ts`, and, for
  `lints.ts`, `service/package/model.ts` (`Model.declaredFilterSourceNames`),
  `service/core/annotations/annotation_reader.ts` and `service/governance/filter.ts` (the `#(filter)`
  route's code). `manifest_keys.ts` reads `service/governance/classification.ts`.
- **Depended on by:** `service/package/package.ts`, which uses all four modules.
  The package-load worker and its protocol use `manifest_keys.ts` and
  `malloynb.ts`. `service/package/model.ts`, `service/model/model_runtime.ts`,
  `service/compile/compile_source.ts` and `service/extracts/extract_scan.ts` use
  `malloynb.ts` to parse and run notebook cells.
- **Rule:** removing a format starts here. Whatever reads a deprecated format
  reads it through this directory, so the import list above is the list of
  places a removal touches. `lints.ts` imports `Model` as a type only, so
  `model.ts` importing `malloynb.ts` makes no value cycle.
