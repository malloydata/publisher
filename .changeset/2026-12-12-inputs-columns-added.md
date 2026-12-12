---
"@malloy-publisher/server": patch
---

The binding check reports a column a table or query gained after publish: `load-input-columns-added` (info)

A published version's contract is fixed once captured, so a column added to a table afterwards is outside it, and until now nothing said so: a same-version reload looked exactly like one with no change. The binding check now compares each table and `.sql()` query an inferred contract reads with the schema it had when the contract was captured, and reports the columns it gained as `load-input-columns-added`, with the new severity `info`. It refuses nothing and changes nothing served. On a publish answer that loads against a kept contract, each input's findings carry `detail.columnsAdded`, naming the columns; `/status` `inputFindings` reports the code, without `detail`, as for every finding. Publish a new version that captures its own contract to take the columns in (a publish naming the old version's `contractLocation` reuses that contract). In this release a load still compiles live, so a source that exposes every column may already answer for one; the contract is what a later release compiles from. A declared contract (`virtual('h')::T`, or `table('t')::T`) names its columns on purpose, so a column outside its type is never reported. See docs/inputs.md, §4 and Appendix A.
