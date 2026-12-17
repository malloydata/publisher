---
"@malloy-publisher/server": minor
"@malloy-publisher/sdk": minor
---

Publisher no longer reads `.malloynb` notebooks

A `.malloynb` in a package is now an ordinary file. It is not compiled, not a model, not listed as a report, and not served. The package loads without it, even when the file would not have compiled, and carries one package warning per such file: code `malloynb-ignored`, severity `warn`, `subject` the file's path. Rewrite each one as a linear `.malloy` report, as [docs/reports.md](docs/reports.md#old-malloynb-files) says, and delete it.

What goes:

- **The reports read.** `GET …/reports` no longer lists a `.malloynb`, and `GET …/reports/{path}` answers 404 for one. In `api-doc.yaml`, `ReportManifest.notebook` and the `ReportCells` schema are removed, and so are `NotebookCell.runQuery`, `newSources` and `queryInfo`, which only a `.malloynb`'s cells carried. `Report.editable` is always true. A generated client loses the `ReportCells` interface and those fields.
- **Queries and the model read on a `.malloynb` path.** `POST …/models/{path}/query` and `GET …/models/{path}` answer 404, as for any file that is not a model. MCP `execute_query` refused such a path before and still does.
- **Compile.** Scopes `append` and `file`, and scope `package` with a `source`, answer 404 for a `.malloynb` `modelPath` ("not a valid model name"). Before, `append` compiled the text against the notebook's cells and the other two answered 400. The `files` overlay of `POST …/models/{path}/compile` takes `.malloy` paths only, so a `.malloynb` entry answers 400. Scope `package` compiles no `.malloynb`.
- **MCP.** `list_reports` no longer lists a `.malloynb`, and `show_report` answers `error://showReport/notFound` for one.
- **The SDK and the Console.** `Report` no longer renders a `.malloynb`, and the SDK's `useModelGivens` hook, which read `ReportCells`, is removed. `report.opened` counts tiles only. The package page no longer shows a root `README.malloynb` as its front page. In the Console, a `.malloynb` path shows "Nothing to open".
- **Warnings.** The codes `deprecated-malloynb-notebook`, `malloynb-cell-refused`, `malloynb-cells-unlisted`, `malloynb-cell-check-failed` and `extract-in-notebook` are no longer reported, so `publisher_report_lint_findings_total` stops counting `malloynb-cell-refused`.
- **The `@malloydata/malloy-sql` dependency** of `@malloy-publisher/server`, which read the format.

Also changed:

- `publisher_deprecated_usage_total{feature="malloynb"}` now counts the `.malloynb` files each load or reload ignores, where it counted the ones it read, so it still shows which installs carry notebooks to rewrite.
- `sourceContentSha` no longer hashes `.malloynb` files, so it changes after the upgrade for a package that has one, and editing one no longer moves it. In watch mode, adding or deleting a `.malloynb` still reloads the package, which refreshes its warnings.
- A `.malloynb` that a `.malloy` file imports is read as that import, as any imported file is, and is not warned. The suffix is matched in any case.
- The consistency scan (`scripts/consistency-scan`) reports each `.malloynb` as `malloynb-ignored`, so a package that holds one WARNS.
- `secureGivens` no longer lists a `.malloynb` among a given's `modelPaths`.
- A `.malloynb` listed in `explores` is reported as a file not found in the package.
- A generated extract keeps its bound generation in a package whose notebook imports a model: that rule existed only because a notebook's cells were not scanned.

**Who is affected:** a package that still ships `.malloynb` files, and a client that reads `notebook` off the report read, runs a notebook cell, or matches the removed codes. **What to do:** see [docs/upgrading-to-0.28.md](docs/upgrading-to-0.28.md). Before upgrading, read `publisher_deprecated_usage_total{feature="malloynb"}` on the release you run now, or list the `.malloynb` files in your packages. After the upgrade each one shows as a `malloynb-ignored` warning. Rewrite each as a linear `.malloy` report.
