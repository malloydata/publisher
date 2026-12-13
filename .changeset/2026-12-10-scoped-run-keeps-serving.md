---
"@malloy-publisher/server": patch
---

A standalone run of named sources keeps everything else serving

**Who is affected:** standalone users who run builds of named sources (`POST …/materializations` with `sourceNames`).

**Before:** such a run wrote a manifest holding only what it built.
- Every stored table it did not name dropped to live until the next full run. That covered `#(materialize)` and `#@ persist` tables and rollups alike.
- Every extract it did not name went offline: each of the extract's readers answered 409 `EXTRACT_AWAITING_BUILD`.
- A run naming only a refused source wrote an empty manifest, so everything stopped serving from its tables.

**Now:** a run of named sources carries forward, unchanged, every entry of the most recent manifest that it neither builds nor carries itself and that the package still plans without refusing, extracts included. Nothing that was serving stops serving.

**Naming:** a persisted view or query may now be named as its author wrote it (`mq`, or `r2 -> v` for a view, as the plan's `authorName` gives it), as well as by its build source's name. A name in `sourceNames` that the package does not declare is now refused with a 400 that names it, rather than accepted as a run that builds nothing.

A run that a host instructs with `buildInstructions` is unchanged.
