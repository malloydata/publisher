---
"@malloy-publisher/server": patch
---

An incremental extension follows its parent by delta only when its watermark is the parent's, by definition as well as by name

**[fix] A possible wrong delta in an incremental extension table.** An incremental `#(materialize)` extension whose watermark has the name of its incremental parent's watermark was refreshed by a delta that starts no later than the parent's own delta, on the assumption that both are one stored column. For a computed watermark that held by name only: an extension that renamed the parent's field away and declared its own of the same name over another column (`loaded_at is event_time` over a parent's `loaded_at is ingest_time`) had its delta bounded by values of the other column, and could miss or repeat rows.

- A computed watermark now counts as the parent's only when the extension computes it as the parent does: the same expression over the same inputs. One it inherits unchanged, or declares again with the same expression, still refreshes by delta.
- Otherwise the extension is rebuilt in full over its parent's table whenever that table changed, as an extension on a different watermark always was, and the package warns with `materialize-extension-full-refresh`, saying the watermark has the parent's name but not its definition.
- A watermark that is a plain column, and every table address, is unchanged.
