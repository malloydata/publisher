---
"@malloy-publisher/server": minor
"@malloy-publisher/sdk": patch
---

Old annotation key forms fail the load, each with its exact rewrite

**[breaking] Every Publisher annotation now follows one key/value style, and a package that still writes an old form fails the publish and the load with `annotation-old-key-form`.** The error names the file, the line, what was written and what to write instead. There is no warning release first. The style: snake_case keys; strings and enums quoted; numbers unquoted; a list written `["a","b"]` (a single value still stands for a one-item list); a bare flag means true and `@false` means false; one home per key; durations in letter units.

| Old form | Write instead |
| --- | --- |
| `merge_key="a,b"` (on `#@ persist`, `#(materialize)`, `#(extract)`) | `merge_key=["a","b"]` |
| `queryMetadata.<name>=` (on `#@`, `#(materialize)`, `##`), `## materialization.queryMetadata.<name>=` | `query_metadata.<name>=` |
| `#@ preaggregate grain="a, b"` | `#(rollup) grain=["a","b"]` |
| `#@ persist { name="t" }` (any key inside `persist`) | `#(materialize) name="t"` |
| a number written as a string: an `#(extract)` `lookback="100"`, `columns="12"`, `colspan="6"`, a given's `range_min="0"` | `lookback=100`, `columns=12`, `colspan=6`, `range_min=0` |
| `lookback="2 days"` (word units) | `lookback="2d"` (`s`, `m`, `h`, `d`, `w`) |
| `## artifact { layout=grid title=Sales }`, a text tile `intro { kind=text }` | `layout="grid" title="Sales"`, `"intro" { kind="text" }` |
| a given's `control=select`, `label=Region`, `suggest { source=products dimension=category }` | the same values quoted |
| `# drill { to=self given=CATEGORY }` | `# drill { to="self" given="CATEGORY" }` |
| `autorun=false` | `autorun=@false` |
| a tile entry's `break=false` | leave `break` out |
| a view's `# break=false` or `# break=@false` | leave `# break` out: the renderer reads any `# break` as on |

An old form written on `#@ persist` is rewritten to `#(materialize)`, where Publisher's keys go: `#@ persist merge_key="a,b"` prints `#(materialize) merge_key=["a","b"]`.

The new spellings load: `merge_key=[…]` on `#(materialize)` and `#(extract)` (an extract's merge key is one column, so a longer list fails with `extract-merge-key-invalid`), and `query_metadata` everywhere `queryMetadata` was read. Names the author chooses (a given's name under `givens { }`, a `query_metadata.<name>`) keep any spelling. JSON keeps camelCase: `publisher.json` and connection `queryMetadata` are unchanged.

The report builder in the Console and the SDK, and the files Publisher generates (a `#(materialize)` build source, the `storage=` rewrite), write only the new forms.

**Who is affected:** a package whose annotations use any old form above. **What to do:** publish it against this release (or a staging server) and apply each rewrite the error prints. `compile_model` at `file` scope reports the same errors at their line. See [docs/packages.md](https://github.com/malloydata/publisher/blob/main/docs/packages.md#old-key-forms).
