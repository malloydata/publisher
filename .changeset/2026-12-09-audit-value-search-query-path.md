---
"@malloy-publisher/server": patch
---

Value lookups run through the same query path as `execute_query`

**[fix] The value lookups `get_context` makes, and the value-index build, now carry the connection's query-metadata layers, including an enforced one, and the environment name, on the statements they send to the warehouse.** Before, those labels were missing from lookup statements. A lookup is also cancelled when the `get_context` request that asked for it goes away, and a storage refusal it meets is attributed as a query's is.
