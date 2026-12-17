---
"@malloy-publisher/server": minor
---

`preaggregate-retired` keeps refusing `#@ preaggregate` and `#(preaggregate)`, with a generic rewrite in place of the exact `#(rollup)` line

**`#@ preaggregate` and `#(preaggregate)`, retired since 0.15.0, still fail the publish and the load as `preaggregate-retired`, and always will: the register row is now a guard.** What 0.27.0 removes is the exact rewrite: the message no longer translates the note's keys into the `#(rollup)` line to write. It quotes the note, its file and line, and says to write `#(rollup)` with the same keys, its grain a list, or to remove a `#@ -preaggregate` line. A tool that parsed the old rewrite out of the message reads the generic one. **What to do:** nothing, unless a package still carries the retired spelling, which already failed to load; `docs/preaggregation.md` says how to write each key on `#(rollup)`. See `docs/upgrading-to-0.27.md`.
