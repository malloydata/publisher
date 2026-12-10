---
"@malloy-publisher/server": patch
---

A gate's givens are read from its terms

**[fix] The givens Publisher reports for a gate are the ones its terms read.** A `$` inside a backticked field name, such as `` `cost $C` = $ROLE ``, was counted as a given: `get_context` listed it among the gate's `given_names`, a report control's suggestions asked for it, and a caller's value for it was dropped. Only `ROLE` is a given there.
