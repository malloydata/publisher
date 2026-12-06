---
"@malloy-publisher/skills": patch
---

A `dlt-sync` skill builds a dlt sync locally and tests its output the way Credible loads it

An author can run a dlt source, check its Parquet against the rules Credible's sync runner loads by, load it into a local DuckLake through Publisher's admin API, and read the table in Malloy. The skill ships a script (`check`, `run`, `reset`), a starter config and model, and `references/contract.md`, which lists the rules, the two places local is stricter or more lenient than Credible, and each refusal with its fix.
