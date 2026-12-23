---
"@malloy-publisher/server": patch
---

Eval skills: fixes from a real improve run

- Two commands of one run that overlap both keep their results. The later one used to write over the earlier one's.
- `R definitions` no longer asks about a term that the question set or a kept edit already settles.
- The results app says why each question failed. A change's page leads with what the change did and its result.
- A missing DuckDB stops the command. It could otherwise skip a check of an edit without a word.
