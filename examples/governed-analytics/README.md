<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# governed-analytics — one package, the whole governance story

A tiny Malloy package that shows how **[givens](../../docs/givens.md)** — one runtime-parameter
mechanism — power three things at once:

- **Interactive filter controls** — `REGION` and `MIN_AMOUNT` become inputs in the notebook
  Parameters panel and scope the `sales` source. → [givens.md](../../docs/givens.md)
- **Source authorization** — `#(access_filter)` gates _who_ may read `orders_secured`. It is enforced as a
  row filter, so a caller it admits nowhere gets 200 with zero rows; a 403 means the gate could not be
  attached at all (here: a referenced given was not supplied).
  → [authorize.md](../../docs/authorize.md)
- **Row-level access** — the same `#(access_filter)` gate that admits the caller also scopes _which
  rows_ they see, with no separate `where:`. → [row-level-access.md](../../docs/row-level-access.md)

…plus **discovery curation** — `index.malloy` is the package's published surface. It exports `sales`
and `orders_secured` and not `orders_base`, so the base source is hidden and a direct query against
it is refused, while the public models still import and extend it. No `publisher.json` key is
involved. → [discovery-and-access.md](../../docs/discovery-and-access.md)

## Files

| File              | Role                                                                                                                |
| ----------------- | ------------------------------------------------------------------------------------------------------------------- |
| `orders.parquet`  | ~4,900 orders over two years across 3 regions × 3 tenants × 3 statuses (no credentials — DuckDB reads it directly). |
| `index.malloy`    | The published surface: imports the two models below and `export { sales, orders_secured }`. Queries go here.        |
| `internal.malloy` | `orders_base`, the shared base source. **Not** exported → hidden + not directly queryable.                          |
| `orders.malloy`   | `REGION` / `MIN_AMOUNT` givens and the `sales` source (interactive controls + `# dashboard`).                       |
| `secured.malloy`  | `TENANTS` given and `orders_secured` — a row-level `#(access_filter)` gate alone.                                   |
| `publisher.json`  | Name and description only. The surface comes from `index.malloy`, so there is no key to set.                        |

## Run it

`governed-analytics` ships in Publisher's default config under the `examples`
environment, so with the server running just open the notebook at
<http://localhost:4000/examples/governed-analytics>
and change the Parameters panel to see the dashboard re-run.

### Run it standalone (live editing)

To edit this package and see changes hot-reload, mount it on its own in watch
mode. `--watch-env` symlinks the package so edits to your source dir are picked
up live:

```bash
# From the repo root — mount this package as an environment named "demo"
mkdir -p /tmp/gov-demo
cp -R examples/governed-analytics /tmp/gov-demo/
cat > /tmp/gov-demo/publisher.config.json <<'JSON'
{
  "frozenConfig": false,
  "environments": [
    { "name": "demo",
      "packages": [{ "name": "governed-analytics", "location": "./governed-analytics" }],
      "connections": [] }
  ]
}
JSON

PUBLISHER_ROOT=/tmp/gov-demo bun run packages/server/src/boot/server.ts --watch-env demo
```

That serves it under the `demo` environment instead — swap `examples` for `demo`
in the URLs and API paths below.

## Try each behavior

All queries go to
`POST /api/v0/environments/examples/packages/governed-analytics/models/<model>/query`.

```bash
API=http://localhost:4000/api/v0/environments/examples/packages/governed-analytics/models

# Givens scope the data (empty REGION filter = all regions):
curl -s -X POST $API/index.malloy/query -H 'content-type: application/json' \
  -d '{"query":"run: sales -> by_region","givens":{"REGION":"us-east"}}'

# Authorize: no identity → 403
curl -s -X POST $API/index.malloy/query -H 'content-type: application/json' \
  -d '{"query":"run: orders_secured -> by_status"}'                          # → 403

# Send TENANTS on every request. The gate references it, and it may not
# carry a default (a gate-referenced given with one is refused at load), so
# an unsupplied given cannot resolve and the request is denied. There is no
# separate admin role — a caller whose identity resolves to every tenant on
# the list simply sees every tenant.

# Authorize + row-level: a caller resolved to all three tenants sees all three…
curl -s -X POST $API/index.malloy/query -H 'content-type: application/json' \
  -d '{"query":"run: orders_secured -> by_tenant","givens":{"TENANTS":["acme","globex","initech"]}}'  # → 3 tenants

# …a caller resolved to one tenant sees only its own rows.
curl -s -X POST $API/index.malloy/query -H 'content-type: application/json' \
  -d '{"query":"run: orders_secured -> by_tenant","givens":{"TENANTS":["acme"]}}'   # → 1 tenant

# A tenant off the allow-list is admitted nowhere: 200 with zero rows, not 403.
curl -s -X POST $API/index.malloy/query -H 'content-type: application/json' \
  -d '{"query":"run: orders_secured -> by_tenant","givens":{"TENANTS":["nope"]}}'   # → 0 rows

# Discovery: orders_base is hidden and not a valid query target → 404
curl -s -X POST $API/index.malloy/query -H 'content-type: application/json' \
  -d '{"query":"run: orders_base -> { aggregate: c is count() }"}'          # → 404
```

> **Security note.** Givens are **caller-asserted** — these gates enforce policy only behind a trusted
> tier that sets `TENANTS` from verified identity. See
> [authorize.md § Security model](../../docs/authorize.md#security-model).

## Learn more

Each file in this package maps to a docs page:

- [givens.md](../../docs/givens.md) — runtime parameters (`REGION`, `MIN_AMOUNT`) and the Parameters panel.
- [authorize.md](../../docs/authorize.md) — `#(access_filter)` source gates (who can query).
- [row-level-access.md](../../docs/row-level-access.md) — given-scoped `where:` (which rows a caller sees).
- [discovery-and-access.md](../../docs/discovery-and-access.md) — `index.malloy` curation and the query boundary.
