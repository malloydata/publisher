---
"@malloy-publisher/server": patch
---

A Databricks describe that runs past its deadline cancels its statement

**A Databricks `DESCRIBE QUERY` that outlasts the describe's deadline is now always cancelled on the warehouse.** Before, when the clock moved between setting the cancel timer and sending the statement, the deadline could fire first and clear the cancel, so the extract was refused as an unreachable origin while the statement kept running.

**Who is affected:** packages with an extract over a Databricks origin that answers slowly. **What to do:** nothing.
