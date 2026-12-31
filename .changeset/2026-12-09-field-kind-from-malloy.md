---
"@malloy-publisher/server": minor
---

BREAKING: a field's `kind` is decided by Malloy, so a renamed column is a `column`

**[breaking] Whether a field is a `column` or a `dimension` now comes from the compiled model, not from reading the model's text.** Publisher used to look for `<name> is` in the field's source text, which went wrong in three ways that change now:

- **A `rename: y is x` field is a `column`**, not a `dimension`: it is the table's column under another name.
- **A field of a source built from a query** (`source: q is s -> { group_by: g is z + 1 }`) is a `column`: it is a column of the query's output, whatever expression made it.
- **A dimension declared after characters outside the Basic Multilingual Plane on its line** (an emoji in an earlier string literal, say) is a `dimension`; it was reported as a `column`.

Every other field keeps its kind. This is the `kind` in the package entity list (`GET …/packages/{packageName}/entities`) and in each source's `sourceSchemas`. `get_context` is unchanged: its cards already use Malloy's own field kinds.

**Who is affected:** a client of the entities API or `sourceSchemas` that treats `column` and `dimension` differently, for instance offering only `dimension`s as business fields. **What to do:** treat a `column` as queryable exactly like a `dimension`; both are grouped and filtered the same way. To present a renamed column as a defined field, declare it with `dimension: y is x` instead of `rename:`. See [docs/upgrading-to-0.24.md](https://github.com/malloydata/publisher/blob/main/docs/upgrading-to-0.24.md).
