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
bun src/boot/server.ts --check --check-tests --config ../../examples/tested-shop/ci/publisher.config.json
```

The config declares a Postgres connection named `shop` whose credentials are
never set. A fixture run replaces it with DuckDB over
`tests/fixtures/small_shop/`, so nothing connects to Postgres.

| File | What it shows |
|---|---|
| `models/orders.malloy` | source tests (composite `unique`, `rows.min`, `recency`, `use=`) and field tests (`not_null`, `accepted_values`, `relationships`, `range`), which run on fixtures in CI and on the warehouse in a data run |
| `orders.test.malloy` | unit tests (`expect.rows`, a golden file, `expect.empty`), access tests across roles with `cases=`, a frozen clock, inline `fixture_rows`, and a strict `xfail` |
| `tests/fixtures/small_shop/` | the fixture set and its `fixture-set.json` (clock, zone, column defaults) |
| `tests/expected/` | the golden file |
| `publisher.json` | the default fixture set, and an override that turns `orders.recency` into a warning |

Add `--check-tests-mutate 25` to plant small bugs in the model and see which
ones the tests catch: deleting either access line is caught, and one
boundary (`< 0` against `<= 0`) is not, since no fixture order totals exactly
0.

To see the tests catch something, add a duplicate order to
`tests/fixtures/small_shop/shop.orders.csv`, or delete the `#(access_filter)`
line in `models/orders.malloy`, and run again.

## On a server

A serving server runs the same model's data tests against its real `shop`
connection: `POST …/packages/tested-shop/test-runs` starts a run,
`GET …/test-results` reads the latest result of each test, and a failure shows
up in the package's warnings and, for a reader-facing test, in `get_context`
([docs/testing.md](../../docs/testing.md#on-a-server)). To watch it end to
end, the server's own spec serves this package over a DuckDB warehouse with a
duplicate order and finds it:

```bash
cd packages/server
bun test src/service/testing/server_runs.e2e.spec.ts
```
