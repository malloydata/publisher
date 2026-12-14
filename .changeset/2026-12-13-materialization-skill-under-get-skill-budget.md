---
"@malloy-publisher/skills": patch
---

The materialization skill fits get_skill again

`malloy-materialization/SKILL.md` had grown past get_skill's tool-result budget, so over MCP it came back without its text. Simulation detail moves to a new `reference/validate.md` and the legacy `#@ persist` detail to `reference/annotation.md`, each linked from the skill; no guidance is dropped. `reference/serving.md` and `reference/why-live.md` now say a table stops serving past its freshness bound (`freshness.max`, else twice the window), as the server does.
