---
"@malloy-publisher/server": patch
---

The binding check reports a column a table gained after publish: `load-input-columns-added` (info)

A published version's contract is fixed when it is published, so a column added to a table afterwards is outside it, and until now nothing said so: a same-version reload looked exactly like one with no change. The binding check now compares each table an inferred contract reads with the schema it had when the contract was captured, and reports the columns it gained as `load-input-columns-added`, with the new severity `info`. It refuses nothing and changes nothing served. On a publish or reload answer, the finding's `detail.columnsAdded` names the columns; `/status` `inputFindings` reports the code, without `detail`, as for every finding. Publish a new version to serve the columns. A declared contract (`virtual('h')::T`) names its columns on purpose, so a column outside its type is never reported. See docs/inputs.md, §4 and Appendix A.
