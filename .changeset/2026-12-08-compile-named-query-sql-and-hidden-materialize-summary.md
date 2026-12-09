---
"@malloy-publisher/server": patch
"@malloy-publisher/cli": patch
---

A named query compiles with includeSql, and `materialize --wait` counts what it cannot name

- **`compile_model` with `includeSql` accepts a named query.** Checking a view body as `query: q is <source> -> { … }`, as the tool description advises, failed with "Internal compiler error … Model has no queries." when `includeSql` was set, because the text has no `run:` to turn into SQL. It now compiles clean and leaves `sql` out. Write `run:` instead when you want the SQL. At scope `append`, `sql` is only ever the SQL of a `run:` in your own text, never a `run:` the saved model ends with, and a given value its type cannot read still answers 400 when the text runs nothing.
- **`malloy-pub materialize --wait` no longer says a package materializes nothing when it built something.** When every materialized item is off the package's published surface (a building block its `index.malloy` does not export), the server counts those items and does not name them. The CLI printed "Package P materializes nothing it can name here." right before reporting the build as ready. It now prints how many items it cannot name and their states, for example `1 item off the package's published surface, counted but not named: 1 built.` It also exits 1 when items in the run failed to build, those it cannot name included; before, a failed item off the published surface left the exit code at 0.
- **Docs say which status a refused reload answers.** A reload that does not compile answers 424. A reload that compiles but that a load check refuses, such as a field outside a source's `#(carries)`, answers 400. Both keep the previous model serving. Extracts docs no longer call the feature unreleased: it shipped in 0.19.0.
