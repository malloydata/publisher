---
"@malloy-publisher/server": patch
---

An incremental extension follows its parent by delta only when its watermark is the parent's, by definition as well as by name

**[fix] A possible wrong delta in an incremental extension table.** An incremental `#(materialize)` extension whose watermark has the name of its incremental parent's watermark was refreshed by a delta coordinated with the parent's: its range starts no later than the parent's own delta start, so it re-reads every row the parent's refresh restated. That is sound only when both are one stored column. For a computed watermark it was checked by name only. An extension that renamed the parent's field away and declared its own of the same name over another column (`loaded_at is event_time` over a parent's `loaded_at is ingest_time`), or over another join (`loaded_at is j.ts` with `j` joined to another source), took the parent's start as a value of its own column. The rows the parent restated were not re-read, and a late event below the extension's own start was missed.

- A computed watermark now counts as the parent's only when the extension defines it as the parent does: the same expression, the same computed fields it reads, and the same joins it reads through. One it inherits unchanged, or declares again with the same definition, still refreshes by delta.
- Otherwise the extension is rebuilt in full over its parent's table whenever that table changed, as an extension on a different watermark always was. The package warns with `materialize-extension-full-refresh`, which says the watermark has the parent's name but not its definition.
- A watermark that is a plain column is unchanged, and so is every table address.
