---
"@malloy-publisher/server": minor
---

An extract's build is counted, timed and costed like any other build

**[feature] Each extract build is reported through the build metrics and log events**: `publisher_materialization_build_total{kind="extract",tier="extract"}` with its outcome and failure class (`billed_read_lost` included), `publisher_materialization_build_duration_ms` (`method` `full` or `delta`), `publisher_materialization_build_read_bytes{tier="extract"}`, and the `materialization.build.finished` / `materialization.build.failed` log events. Before, an extract build was only counted in the run's tally. An extract's manifest entry now carries `queryCostBytes`, the bytes its origin read scanned, when the warehouse reports them (null for a chained extract, which reads no warehouse, and for a delta).

**Who is affected:** operators with dashboards over the build metrics. **What to do:** nothing; a new `kind` and `tier` value appear.
