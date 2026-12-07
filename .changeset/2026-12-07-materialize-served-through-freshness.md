---
"@malloy-publisher/server": patch
---

An extension served through a `#(materialize)` table honours its own `#@ freshness`

**An extension of a `#(materialize)` source that owns no table of its own now folds its own `#@ freshness.window` and `#@ freshness.fallback` into the table's, as one served through a `#@ persist` table already did.** Before, they were ignored. A `#@ freshness.fallback="live"` over a base declaring `freshness.fallback="stale_ok"` kept serving the stale table past its window, where the extension asked for live answers. Now the table takes the narrowest window and the stricter fallback, so it answers live once the window passes.

**[breaking] An invalid value there now fails the publish and the load** (`persist-invalid`), as it does everywhere else. Before, it loaded and did nothing.

An extension that writes no `#@ freshness` of its own is unchanged: it folds nothing, so its base's `stale_ok` still holds. **Who is affected:** a package with `#@ freshness.*` on an extension of a `#(materialize)` source. **What to do:** fix an invalid value; to keep stale answers, remove the extension's `fallback="live"`. See [docs/materialization.md](https://github.com/malloydata/publisher/blob/main/docs/materialization.md#freshness-a-window-and-a-fallback).
