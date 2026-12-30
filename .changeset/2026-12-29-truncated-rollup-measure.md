---
"@malloy-publisher/server": patch
---

A `#(rollup)` measure of a truncated time, such as `max(ts.day)`, no longer stops the model's other rollups from building

Such a measure left every rollup of its model file unbuilt, and the run still reported success with nothing said. Now the others are built and served, and only that measure is answered live: the package warns `rollup-not-built` and the run lists it in `metadata.refusedSources`, both naming the measure and the reason (`unreadable_measure`). To store it too, declare the truncated time as a dimension and aggregate that ([Pre-aggregation](https://github.com/malloydata/publisher/blob/main/docs/preaggregation.md)).
