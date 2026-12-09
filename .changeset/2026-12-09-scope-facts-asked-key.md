---
"@malloy-publisher/server": patch
---

Binding a manifest that names one table per bound set keeps less in memory and walks each source fewer times

After a bind, Publisher records what each source's row scope and gates read, for every set of stored tables an answer can read. A manifest that binds tables by name binds one set per table, so the record held an entry per source and set, keyed by text spelling every source in both sets, and walked a source again for each set it might read differently. Each source now keeps its walks, each with the sources it asked about, and any set holding the same of those is answered by that walk, so a walk is taken once per distinct path and kept once per distinct result.
