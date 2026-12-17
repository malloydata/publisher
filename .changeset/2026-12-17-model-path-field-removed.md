---
"@malloy-publisher/server": minor
---

The model response no longer carries `modelPath`; read `path`

**[breaking] `GET …/packages/{pkg}/models/{path}` no longer returns `modelPath`, the alias of `path` deprecated since 0.9.15.** The API spec never declared it. The SDK already reads `path` first, and falls back to `modelPath` only for an older server. **What to do:** read `path`. See *Upgrading to 0.27.0*, at the top of these notes.

## Upgrading

### API clients and hosts

| Situation | Before | After | What to do |
| --- | --- | --- | --- |
| `modelPath` on the model response, `GET …/packages/{pkg}/models/{path}` (deprecated since 0.9.15, never in the API spec) | The model's path, beside `path` | Absent | Read `path`, which every release since 0.9.15 returns |
