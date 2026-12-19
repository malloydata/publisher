---
"@malloy-publisher/server": minor
---

A delta from a ledger the table has outgrown rebuilds in full

**[breaking]** **Hosts:** an incremental table's ledger entry now names the build its boundary describes (`builtGeneration`, opaque, echoed as the rest of the ledger is). Before a delta, Publisher reads the table's build stamp: when it names a newer build at the same address than the echoed ledger describes (a reseed or a delta landed on another runner and its manifest never reached you), the table is rebuilt in full instead of advanced, reported `refresh: "full"` and counted under the new step reason `table_rebuilt_since_ledger`. So a re-sent delta may reseed. This closes a hole where a merge-keyed delta across runners could write a key twice.
