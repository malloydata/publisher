---
"@malloy-publisher/server": patch
---

A query may read through a model join that has the same name as a locked source

`run: obs -> { group_by: species.species_name }`, where the model declares `join_one: species on …` on `obs` and `species` carries an `#(authorize)` lock, was refused with a 403 (or a 404 for a source the package does not export) to a caller that lock refuses. The same join declared as `join_one: sp is species` and read as `sp.species_name` returned rows. Both now return rows, as [docs/authorize.md](docs/authorize.md) has always said: a gate on a joined source does not fire through a join the model declares.

The check before compiling still refuses every other mention of a locked source's name to a caller its lock refuses: as the run target, in a join the query writes, on its own (in a comment or a string too), or after another join.
