---
"@malloy-publisher/server": minor
---

`#(freshness)` and a top-level `freshness` in `publisher.json` are refused

**[breaking] A note on `#(freshness)` or `##(freshness)`, in any case, and a `freshness` at the root of `publisher.json`, now fail the publish and the load** with `freshness-key-unknown`. Publisher never read either, and ignored both without a word, so an author could take the data for held to an age that nothing checked.

A version that is already published and has one stops answering at the first start on 0.33.0: it answers 400 with the message, and `loadErrors` in `GET /status` lists it. The package's other versions, and other packages, answer as before. To find such versions, the first start on 0.33.0 compiles every version that is not archived again before the server is ready, so it takes longer than usual, once. The update to Malloy 0.0.443 asks for the same compile, and the two are one.

Today's settings are unchanged: `freshness.window`, `freshness.max` and `freshness.fallback` inside `#(materialize)`, `#(rollup)`, `#(extract)` and `#(index)`, each with the keys that it takes, and `materialization.freshness` in `publisher.json`.

**[breaking] A published version that cannot load for what its `publisher.json` says answers 400 with the reason.** It answered 503 and named the server's log. A file that could not be read still answers 503.

**What to do.** Before you upgrade, search your model files for `(freshness)`, in any case, and each `publisher.json` for a `freshness` that is not inside `materialization`. Remove it, or write it where Publisher reads it, as `#(materialize) freshness.max="48h"` on the table or `"materialization": { "freshness": { "window": "24h" } }` in `publisher.json`. Then publish a new version. See [docs/freshness.md](https://github.com/malloydata/publisher/blob/main/docs/freshness.md).
