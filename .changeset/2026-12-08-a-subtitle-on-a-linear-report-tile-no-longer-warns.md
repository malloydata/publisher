---
"@malloy-publisher/server": patch
---

A `# subtitle` or `# borderless` on a linear report's tile no longer warns

A linear report shows a tile's `# subtitle` and `# borderless`, as a grid report does, but the package load reported both as `Unknown render tag` unless a grid report also named the view. The bundled `storefront` package loaded with three of these warnings from `category-review.malloy`. `# colspan` and `# break` on a linear report's tile still warn, because a linear report is one column. See [docs/reports.md](docs/reports.md).

The value index for local development is also documented in plain terms: givens listed under `retrieval.dimensionValues.givens` in `publisher.config.json` are passed to every value read, so any source that filters on one is indexed for the listed values only. See [Narrowing the value index for local development](docs/configuration.md#narrowing-the-value-index-for-local-development). The `storefront` example now tags `category`, `brand`, `region` and a new `customer_city` dimension `#(index)`, so value search finds them.
