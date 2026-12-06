---
"@malloy-publisher/server": minor
---

The drop metric spells an extract's tier `extract`

**[change] `publisher_materialization_drop_tables_total{tier}` counts a dropped extract generation (or a table an older release recorded in a storage destination) as `tier="extract"`, not `tier="storage"`.** `extract` is now the one word for the place an extract lives, on every wire field and metric label: it is already `RefusedSource.tier`'s value for an extract's refusal, and the build metrics use it too.

**Who is affected:** operators with a dashboard or alert on `publisher_materialization_drop_tables_total{tier="storage"}`. **What to do:** change the selector to `tier="extract"`. The series under `storage` stops growing after the upgrade.
