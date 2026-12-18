---
"@malloy-publisher/server": minor
---

BREAKING: a source's entities no longer carry `agentHidden`

**`SourceEntities.agentHidden` on `GET …/packages/{pkg}/entities`, always `false` since 0.23.0 when `#(agent-hidden)` stopped having any effect, is removed**, from the response and from the API spec. **What to do:** stop reading it; a package curates what discovery shows with its `index.malloy` (`docs/discovery-and-access.md`). See `docs/upgrading-to-0.27.md`.
