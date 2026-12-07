---
"@malloy-publisher/server": minor
"@malloy-publisher/sdk": patch
---

Old annotation key spellings fail the load, each with its exact rewrite

**[breaking] A package that writes one of these older annotation spellings now fails the publish and the load with `annotation-old-key-form`.** The error names the file, the line, what was written and what to write instead. There is no warning release first.

| Old form | Write instead |
| --- | --- |
| `merge_key="a,b"` (on `#@ persist`, `#(materialize)`, `#(extract)`) | `merge_key=["a","b"]` |
| `queryMetadata.<name>=` (on `#@`, `#(materialize)`, `##`), `## materialization.queryMetadata.<name>=` | `query_metadata.<name>=` |
| `#@ preaggregate grain="a, b"` | `#(rollup) grain=["a","b"]` |
| `#@ persist { name="t" }` (any key inside `persist`) | `#(materialize) name="t"` |
| a number written as a string: an `#(extract)` `lookback="100"`, `columns="12"`, `colspan="6"`, a tile entry's `rowspan="2"`, `row="1"` or `col="1"`, a given's `range_min="0"` or `range_max="100"` | the number unquoted: `lookback=100`, `columns=12`, `colspan=6`, `rowspan=2`, `range_min=0` |
| `lookback="2 days"` (word units) | `lookback="2d"` (`s`, `m`, `h`, `d`, `w`) |

An old form written on `#@ persist` is rewritten to `#(materialize)`, where Publisher's keys go: `#@ persist merge_key="a,b"` prints `#(materialize) merge_key=["a","b"]`.

The new spellings load: `merge_key=[…]` on `#(materialize)` and `#(extract)` (an extract's merge key is one column, so a longer list fails with `extract-merge-key-invalid`), and `query_metadata` everywhere `queryMetadata` was read. Names the author chooses (a given's name under `givens { }`, a `query_metadata.<name>`) keep any spelling. JSON keeps camelCase: `publisher.json` and connection `queryMetadata` are unchanged.

Report, given and drill tags still read a value bare or quoted alike, and `autorun=false` and a `break=false` still load. The quoted forms are preferred (`layout="grid"`, `"intro" { kind="text" }`, `control="select"`, `autorun=@false`), and they are what the report builder in the Console and the SDK now writes. The files Publisher generates (a `#(materialize)` build source, the `storage=` rewrite) write only the new forms.

**Who is affected:** a package whose annotations use any old form above. **What to do:** publish it against this release (or a staging server) and apply each rewrite the error prints. `compile_model` at `file` scope reports the same errors at their line. See [docs/packages.md](https://github.com/malloydata/publisher/blob/main/docs/packages.md#old-key-forms).
