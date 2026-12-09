---
"@malloy-publisher/server": patch
"@malloy-publisher/cli": patch
---

A named query compiles with includeSql, and `materialize --wait` counts what it cannot name

- **`compile_model` with `includeSql` accepts a named query.** Checking a view body as `query: q is <source> -> { … }`, as the tool description advises, failed with "Internal compiler error … Model has no queries." when `includeSql` was set, because the text has no `run:` to turn into SQL. It now compiles clean and leaves `sql` out. Write `run:` instead when you want the SQL. At scope `append`, `sql` is the SQL of a `run:` in your own text, a `run:` of a query the model names included, and never of a `run:` the saved model or a notebook cell ends with. A given value its type cannot read still answers 400 when the text runs nothing.
- **`malloy-pub materialize --wait` no longer says a package materializes nothing when it built something.** When every materialized item is off the package's published surface (a building block its `index.malloy` does not export), the server counts those items and does not name them. The CLI printed "Package P materializes nothing it can name here." right before reporting the build as ready. It now prints how many items it cannot name and their states, for example `1 item off the package's published surface, counted but not named: 1 built.`
- **`malloy-pub materialize --wait` exits 1 when a run fails to build any source (was 0).** It reads the run manifest's `failures`, so this covers a named item, an item off the published surface, and an upstream source a `--source` run built along the way. A CI step that tolerated a known-failing source will now fail. The warning also says where queries on a failed item come from: answered live, or from the last good build when a rebuild failed and the older table still serves.
- **Docs say which status a refused reload answers.** A reload that does not compile answers 424. A reload that compiles but that a load check refuses, such as a field outside a source's `#(carries)`, answers 400. Both keep the previous model serving. Extracts docs no longer call the feature unreleased: it shipped in 0.19.0.
