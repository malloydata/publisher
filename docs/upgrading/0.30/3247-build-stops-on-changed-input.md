---
section: operators
breaking: yes
situation: (0.30.1) A run of a published version that builds a stored table, view, query, rollup or extract over an input that no longer holds what the version was published with (a table or column gone, or a column of another type), also when the build only joins that input or never uses the changed column
before: the build reads the input as it is now and replaces the table, unless DuckDB 2.0 itself made the new type
after: the run checks the version's inputs before it builds. Each build that reads such an input fails with the `code` `source_refused` and `retryable: false`, and writes nothing. The input is refused for the whole source, not for a column: a build that extends or joins it, at any depth, fails even if it uses no changed column. The table built before stays in the run's manifest and goes on answering, as old as it is. The run's other tables build. An input that only gained columns or widened, or that could not be read, stops nothing
action: repair the input, or publish a new version that reads it as it is now; the next run builds again. To build over changed inputs as before, set `refuseOnDrift` to `false` (`PUBLISHER_REFUSE_ON_DRIFT=false`), which also stops refusing queries over them
check: Look in `/status` and in each version's `inputFindings` for refused inputs that a scheduled run builds over.
rollback: An earlier 0.30 builds over a changed input again and replaces the table that was kept.
---
