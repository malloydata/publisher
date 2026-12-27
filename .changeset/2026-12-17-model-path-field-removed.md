---
"@malloy-publisher/server": minor
---

The model response no longer carries `modelPath`; read `path`

**[breaking] `GET …/packages/{pkg}/models/{path}` no longer returns `modelPath`, the alias of `path` deprecated since 0.9.15.** The API spec never declared it. The SDK already reads `path` first, and falls back to `modelPath` only for an older server. **What to do:** read `path`. See `docs/upgrading-to-0.27.md`.
