<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# tested-shop

A small shop model with its tests beside it. Every kind of test
[docs/testing.md](../../docs/testing.md) describes is here, and all of them run
with no warehouse:

```bash
cd packages/server
bun src/server.ts --check --check-tests --config ../../examples/tested-shop/ci/publisher.config.json
```

The config declares a Postgres connection named `shop` whose credentials are
never set. A fixture run replaces it with DuckDB over
`tests/fixtures/small_shop/`, so nothing connects to Postgres.

| File | What it shows |
|---|---|
| `models/orders.malloy` | source tests (composite `unique`, `rows.min`, `recency`, `use=`) and field tests (`not_null`, `accepted_values`, `relationships`, `range`), each `on="both"` so CI runs them on fixtures and a data run on the warehouse |
| `orders.test.malloy` | unit tests (`expect.rows`, a golden file, `expect.empty`), access tests across roles with `cases=`, a frozen clock, inline `fixture_rows`, and a strict `xfail` |
| `tests/fixtures/small_shop/` | the fixture set and its `fixture-set.json` (clock, zone, column defaults) |
| `tests/expected/` | the golden file |
| `publisher.json` | the default fixture set, and an override that turns `orders.recency` into a warning |

To see the tests catch something, add a duplicate order to
`tests/fixtures/small_shop/shop.orders.csv`, or delete the `#(access_filter)`
line in `models/orders.malloy`, and run again.
