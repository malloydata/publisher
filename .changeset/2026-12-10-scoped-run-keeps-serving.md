---
"@malloy-publisher/server": patch
---

A standalone run of named sources keeps everything else serving

**Who is affected:** standalone users who run builds of named sources (`POST …/materializations` with `sourceNames`).

Before, such a run wrote a manifest holding only what it built, so every extract it did not name went offline: each of its readers answered 409 `EXTRACT_AWAITING_BUILD` until the next full run. A run naming only a refused source wrote an empty manifest, so every stored table also dropped to live.

Now a run of named sources carries forward, unchanged, every entry of the most recent manifest that it neither builds nor carries itself, extracts included. Nothing that was serving stops serving.

A name in `sourceNames` that the package does not declare is now refused with a 400 that names it, rather than accepted as a run that builds nothing. A declared name is a persist, `#(materialize)` or rollup source of the package's build plan (planned or refused), or an extract's query.

A run that a host instructs with `buildInstructions` is unchanged.
