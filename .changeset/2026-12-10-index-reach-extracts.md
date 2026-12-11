---
"@malloy-publisher/server": patch
---

An index over an extract's reader names the extract it reads, and a run's new data refreshes the values index

**Who is affected:** packages with an `#(index)` dimension on a source that reads an `#(extract)`: a reader of its table (`credible.table('orders')`) or an extension of a query-shaped target (`orders_q extend { … }`).

**Hosts.** The build plan's `indexes` listed `readsSourceEntityIds: []` for such a dimension, which the re-embedding recipe reads as "no run changes this index", so a new generation was never re-embedded. It now lists the extract's address, which is the same for every generation and is the key a run's manifest names, so the recipe re-embeds the index after each run that builds one. An extract the plan refuses has no table and is not listed. See [docs/materialization.md](docs/materialization.md#re-embedding-dimensional-indexes-after-a-run).

**Standalone.** The values `get_context` searches (`dimensional_value`) were read again only when the package loaded, and even a reload reused a stored read for up to 24 hours, so a run that bound a new extract generation or a rebuilt stored table left them stale. Now, once a run's bind commits, the values index is rebuilt in the background, with no reload. A dimension whose bound tables are listed in the plan is re-read only when one of them changed, and keeps its stored read otherwise. A dimension the plan lists as `null` or does not list, or any dimension while the served plan cannot be read (as during an extract-plan refresh), is keyed on every bound table: it is re-read after any bind, and once after upgrading if the package has bound tables. A dimension that reads no bound table keeps its stored read.
