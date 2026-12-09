---
"@malloy-publisher/server": patch
---

A query on a source that narrows its base with `include` is answered from the base's rollup

**[fix] `source: public_orders is orders include { public: region, revenue; private: * }` reads `orders`' `#(rollup)`.** Publisher found a source's base by reading its declaration's text, and that reader knew only `<name> is <base>` and `<name> is <base> extend { … }`. A source written with `include { … }`, with or without a trailing `extend`, had no base, so every query on it was answered live, in its own file, in another file, and through a curated `index.malloy`. The base is now read from Malloy's own parse tree of the declaring file, for every form, and resolved in that file's own compile. Each field keeps the access the `include` gives it on the rollup: a grain dimension or measure it makes `private` or `internal`, or leaves out, stays hidden, and a query that reads one is refused, as live refuses it. **What to do:** nothing; queries that read only the grain and stored measures are answered from the rollup. See [docs/preaggregation.md](docs/preaggregation.md).
