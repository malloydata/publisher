---
"@malloy-publisher/server": patch
---

A shutdown stops the materialization runs it would otherwise abandon

A SIGTERM ended the process within milliseconds while a build ran: the run's warehouse statement kept running (and billing), and the run was only marked `FAILED` at the next boot. A graceful shutdown now aborts every run in flight, so its in-process cancel fires (a BigQuery job's cancel, a Postgres cancel, a DuckDB interrupt), and waits up to `shutdown.runCancelSeconds` (default 10) for the runs to unwind before it closes the store. Each one records `FAILED` with `Interrupted: the server shut down`. `shutdown.runDrainSeconds` (default 0) lets a run finish first: the shutdown waits that long before it interrupts anything. Allow for them in `terminationGracePeriodSeconds`: a shutdown takes about `max(shutdown.drainDurationSeconds, shutdown.runDrainSeconds + shutdown.runCancelSeconds) + shutdown.gracefulCloseTimeoutSeconds`. See [docs/local-state.md](docs/local-state.md#a-run-and-a-shutdown).

An interrupted run now says so in a way a host can act on. A run the shutdown interrupted, and a run the next boot (or the lease sweep) finds unsettled, records `metadata.errorCode` `RUN_INTERRUPTED` and `metadata.errorRetryable` `true`, beside its `FAILED` status and its existing message. **What to do:** a host that retries on `errorRetryable` now retries these too; one that shows run errors can show `RUN_INTERRUPTED` as "the server went away", not as a build failure.

A build statement no longer runs on after a Publisher process that dies without a shutdown. A Postgres build session sets `client_connection_check_interval` to 10 s (Postgres 14 and later; skipped where the database refuses it), so the database cancels the statement once its client is gone. An extract's Snowflake build session sets `ABORT_DETACHED_QUERY = TRUE` (best-effort, logged when the role may not), so Snowflake aborts its read rather than letting it run, and bill, to its timeout. Query sessions are unchanged.

Every stored build statement now names its run, whatever `query.metadataEnabled` says, so a statement a dead process left running can be found and cancelled: a BigQuery job label and a Snowflake `QUERY_TAG` property `publisher_run` (the run's record id), and, on Postgres, the build session's `application_name` (`malloy-publisher/build/build/<run id>`). Statement text is unchanged on every backend. See [docs/query-metadata.md](docs/query-metadata.md#the-run-tag-on-build-statements).

**What to do on Snowflake:** stored builds on a Snowflake connection share the connector's session pool with queries, so Publisher does not set `ABORT_DETACHED_QUERY` for them. Run `ALTER USER <publisher user> SET ABORT_DETACHED_QUERY = TRUE` once so Snowflake aborts a build statement a dead process left running; it is harmless for queries too. See [docs/local-state.md](docs/local-state.md#a-run-and-a-shutdown).

address: shape-only snowflake
