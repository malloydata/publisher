---
"@malloy-publisher/server": patch
"@malloy-publisher/sdk": patch
---

The model GET lists the files a model imports

`GET …/models/{path}` gains `imports`: the package-relative paths of the files the model imports
directly, in import order. Read it instead of parsing `modelDef`, the compiler's internal structure,
whose `imports` hold the server's own file paths. The SDK reads `imports` now, and falls back to
`modelDef` for an older server. A later release removes `modelDef` from this response.
