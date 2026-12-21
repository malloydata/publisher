---
"@malloy-publisher/skills": patch
---

The `dlt-sync` skill runs a dlt source into a local DuckLake from your own machine, with no state file

`dlt_sync.py run` pulls a dlt source in-process, as `check` does, and commits each range through Publisher's admin API: a keyed merge, or a replace under a row-drop guard. It reads each table's newest cursor value and exact row count from the table before every pull, so a snapshot expiry no longer loses a stream's window. A replace stream whose source now returns nothing empties its table within the row allowance and is refused over it, the rule `docs/ingest-design.md` §4 states for the hosted builder too, and the `dataAsOf` it prints is the end of the stream's newest range that is in, the meaning that design gives it. Each load carries an `Idempotency-Key`, a range that fails ends only its own stream, a second `run` of a sync is refused while one holds its lock, and `reset` starts a sync over. The setup is Postgres, Publisher v0.26.3 or newer (`npx @malloy-publisher/server@latest`) and `uv run`; the skill also ships the dlt child and a model template that reads the tables with `lake.table('<sync>.<stream>')::T`.
