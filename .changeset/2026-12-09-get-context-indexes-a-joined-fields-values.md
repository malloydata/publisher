---
"@malloy-publisher/server": patch
---

get_context finds the values of a joined `#(index)` field on the source that joins it

When a served source joins a source that is not served (`export { obs }`, with `obs` joining `species`), an `#(index)` dimension of the joined source is now indexed on the joining source, read as `run: obs -> { group_by: species.species_name }`. Only the joining source's gate decides whether the values are read, the same as for a query, since a gate on a joined source does not fire through the join ([docs/authorize.md](docs/authorize.md)). Before, those values were never indexed, so a search for one found nothing.
