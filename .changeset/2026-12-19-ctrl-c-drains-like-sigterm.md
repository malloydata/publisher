---
"@malloy-publisher/server": patch
---

Ctrl+C (SIGINT) and, on Windows, Ctrl+Break (SIGBREAK) shut the server down gracefully, as SIGTERM does

Before, only SIGTERM ran the graceful shutdown: on Ctrl+C the process ended at once, so a materialization run in flight was left for the next boot to record, the store was not closed, and access records still waiting were lost. Now SIGINT and SIGBREAK run the same shutdown: readiness fails, the runs in flight are interrupted and recorded `FAILED` with `RUN_INTERRUPTED` (retryable), and the store closes before the process exits `0`. A second Ctrl+C, a second or more after the first, exits at once with `130` (`149` for Ctrl+Break); one within a second is the same keypress forwarded by `npm run`, `npx` or `bun run`, and is ignored.

On Windows SIGTERM cannot be caught, so stop a server there with Ctrl+C or Ctrl+Break in its console, or a service manager that sends a console Ctrl+C. See [docs/local-state.md](docs/local-state.md#a-run-and-a-shutdown).
