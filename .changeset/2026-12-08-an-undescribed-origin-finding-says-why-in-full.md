---
"@malloy-publisher/server": patch
---

An extract whose origin could not describe its query says why in full

`extract-origin-incompatible` and `extract-origin-unreachable` named only the first line of the warehouse's error, so a missing table or a denied read showed as `SQL compilation error:` or `Error(s) compiling model:`, cut off before its cause. The finding's message now carries the whole error on one line (every compile problem, every line of the driver's message), and a new `detail` on the `ExtractFinding` names the connection, the query as sent (or that it did not compile) and the error, for an operator. Every other message that quoted an error's first line (an extract query that does not compile on its own, an origin that cannot be opened) quotes it whole too.
