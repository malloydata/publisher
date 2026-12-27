---
"@malloy-publisher/server": patch
---

An opt-in sweep re-checks every loaded version's inputs

**[new] `inputs.recheckSweepSeconds` (`PUBLISHER_INPUTS_RECHECK_SWEEP_SECONDS`, `--inputs-recheck-sweep-seconds`) re-checks every loaded published version's inputs on Publisher's own timer, every that many seconds.** Before, the timer re-checked only a version holding a refusal, so a column retyped or dropped under a version no query reached went unseen until its next load. Each re-check takes the same path as a `mode: refused` re-check: its delay is spread by a fifth either way, an environment runs at most two timed re-checks at once, of which the sweep takes at most one, so it never holds back the re-check that heals a refused version, and each takes the version's lock and is admitted by the memory governor. It stops when the version unloads or the server closes. The interval is at most 1,700,000 seconds. **Off by default (`0`):** each pass reads the schema of every table a version reads, uncached, and on Snowflake a `DESCRIBE` can resume a suspended warehouse. See [docs/inputs.md](docs/inputs.md#4-the-binding-check).
