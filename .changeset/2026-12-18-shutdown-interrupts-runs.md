---
"@malloy-publisher/server": patch
---

A shutdown stops the materialization runs it would otherwise abandon

A SIGTERM ended the process within milliseconds while a build ran: the run's warehouse statement kept running (and billing), and the run was only marked `FAILED` at the next boot. A graceful shutdown now aborts every run in flight, so its in-process cancel fires (a BigQuery job's cancel, a Postgres cancel, a DuckDB interrupt), and waits up to `shutdown.runCancelSeconds` (default 10) for the runs to unwind before it closes the store. Each one records `FAILED` with `Interrupted: the server shut down`. `shutdown.runDrainSeconds` (default 0) lets a run finish first: the shutdown waits that long before it interrupts anything. Allow for both in `terminationGracePeriodSeconds`. See [docs/local-state.md](docs/local-state.md#a-run-and-a-shutdown).

An interrupted run now says so in a way a host can act on. A run the shutdown interrupted, and a run the next boot (or the lease sweep) finds unsettled, records `metadata.errorCode` `RUN_INTERRUPTED` and `metadata.errorRetryable` `true`, beside its `FAILED` status and its existing message. **What to do:** a host that retries on `errorRetryable` now retries these too; one that shows run errors can show `RUN_INTERRUPTED` as "the server went away", not as a build failure.
