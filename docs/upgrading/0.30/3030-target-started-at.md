---
section: operators
breaking: no
situation: The store's `materialization_targets` table
before: it has no `started_at` column
after: startup adds one nullable column, `started_at` (migration `materialization_target_started_at`)
action: nothing
rollback: 0.29.x opens a store that has `materialization_targets.started_at` and ignores the column.
---
