---
section: clients
breaking: yes
situation: One contract (`contractLocation`) for a version in two environments whose connections name another default project or storage destination
before: each environment reads the table that its own connections lead the name to
after: the second environment refuses what reads the table, with `load-table-resolves-elsewhere`, and leaves the contract as it is
action: name a contract for each such environment, each captured there. Or, where only the BigQuery project differs, set `tableMoves` to `follow` on the second environment
---
