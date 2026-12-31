---
"@malloy-publisher/server": patch
---

Eval skills: fixes from a real improve run

- One command of a run works at a time. A second is refused at once and told which one is running; it used to write over the first one's result. `R judge-check`, `R show` and `R unlock` may still run beside another.
- `R definitions` no longer asks about a term that the question set or a kept edit already settles.
- The results app says why each question failed. A change's page leads with what the change did and its result.
- A missing DuckDB stops the command. It could otherwise skip a check of an edit without a word.
