---
"@malloy-publisher/server": minor
---

Freshness v1: a table's freshness is its own declaration, else the package default, and nine checks warn

**[breaking] A table's freshness is its own declaration, else `materialization.freshness` in `publisher.json`, else none.** A model file's `## freshness` (and `## materialization.freshness`) is no longer read and warns `freshness-key-unknown`; a table that took its window or fallback from it takes the package default, or none. A rollup over a stored base follows that base's resolved freshness for every key it does not write; one over a live source takes its own keys, else the package default.

**[breaking] Nothing folds freshness across a table's sources.** An extension with no table of its own follows its base's table: its own `#@ freshness.*` keys are no longer folded in (the narrowest window, the strictest fallback), and warn `freshness-key-on-follower`. Two sources that build the same SQL into one table each keep their own freshness on the build plan; a standalone run stamps the table with the declaration of the source whose `sourceID` sorts first, and the package warns `freshness-shared-table-mismatch`.

**Nine checks, each a warning in this release and a load failure from the next:** `freshness-schedule-with-window`, `freshness-reader-fresher-than-input`, `freshness-key-on-follower`, `freshness-shared-table-mismatch`, `freshness-max-below-window`, `freshness-fallback-not-allowed`, `materialization-key-unknown`, `freshness-key-unknown` and `freshness-max-below-schedule-gap`. A schedule beside a fallback with no window is now allowed at publish.

**Who is affected:** a package with a model-file `## freshness`, an extension writing its own `#@ freshness`, or sources sharing a table with different freshness. **What to do:** see [docs/upgrading-to-0.27.md](https://github.com/malloydata/publisher/blob/main/docs/upgrading-to-0.27.md) and [docs/freshness.md](https://github.com/malloydata/publisher/blob/main/docs/freshness.md#freshness-v1-resolution-and-checks).
