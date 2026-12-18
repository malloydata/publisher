---
"@malloy-publisher/server": patch
---

A shutdown stops the materialization runs it would otherwise abandon

A SIGTERM ended the process within milliseconds while a build ran: the run's warehouse statement kept running (and billing), and the run was only marked `FAILED` at the next boot. A graceful shutdown now aborts every run in flight, so its in-process cancel fires (a BigQuery job's cancel, a Postgres cancel, a DuckDB interrupt), and waits up to `shutdown.runCancelSeconds` (default 10) for the runs to unwind before it closes the store. Each one records `FAILED` with `Interrupted: the server shut down`. `shutdown.runDrainSeconds` (default 0) lets a run finish first: the shutdown waits that long before it interrupts anything. Allow for both in `terminationGracePeriodSeconds`. See [docs/local-state.md](docs/local-state.md#a-run-and-a-shutdown).
