---
"@malloy-publisher/skills": patch
---

The `dlt-sync` skill ships built-in sources: `builtin:stripe`, `builtin:github` and `builtin:url`

`check` and `run` take `builtin:<name>` as well as `<file.py>:<source>`. Stripe's `charges` and `charges_full`, GitHub's `issues`, `pull_requests` and `commits`, and one file over `https` (csv, parquet, xlsx or json) are ordinary dlt sources the skill carries, tested against recorded fixtures. `dlt_sync.py manifest` prints what each declares, and the skill's pins and hashed lock add their dependencies.
