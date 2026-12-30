---
"@malloy-publisher/server": minor
"@malloy-publisher/sdk": minor
---

A compiled document's cells no longer carry `markdown`

A cell of `CompileResult.document.cells` (`POST …/compile` and the MCP tool `compile_model`) no longer has `markdown`. It repeated prose that the cell's `text` holds.

**What to do.** Read the prose from the cell's `text`; `proseLines` names its lines. A report's text tile keeps its `markdown`.
