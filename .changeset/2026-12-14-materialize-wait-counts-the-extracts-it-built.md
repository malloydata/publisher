---
"@malloy-publisher/cli": patch
"@malloy-publisher/server": patch
---

`malloy-pub materialize --wait` counts the extracts its run built, and a run's built count leaves out entries it only carried forward

A package of extracts, with no `#(materialize)` or `#(rollup)` item, printed `Package <name> materializes nothing.` after a run that built them. It now says `Package <name> has no #(materialize) or #(rollup) item. This run built <n> extracts.`, and a package that lists items adds `This run also built <n> extracts.`. An entry whose `builtAt` is before the run started (an extract a `--source` run left alone) is not counted as built, in the CLI's line and in the run's `sourcesBuilt`.
