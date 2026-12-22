---
"@malloy-publisher/server": patch
---

publisher.db: index builds stop writing `catalog_nodes`, `catalog_edges` and `dimension_values`

**[change] Three retrieval tables nothing read are no longer written.** Every index build wrote a copy of the
package's catalog (`catalog_nodes`, `catalog_edges`) and of its indexed dimension values (`dimension_values`),
and nothing read them back: `get_context` searches the catalog and values it holds in memory. Builds now skip
the writes, and migration `0035_empty_retrieval_copies` empties the tables. The tables stay, so a server rolled back to 0.28.x
opens the store and writes them again on its next build, and a package or environment delete still clears
them. 0.31.0 drops them; no release before 0.29.0 opens a store without them. `get_context`
answers are unchanged. See [docs/migrations.md](docs/migrations.md#dropping-a-table) and #2850.
