---
"@malloy-publisher/server": patch
---

A day stored in one time zone is no longer cut again in another when a different source reads it

A `#(materialize)` source that cuts a timestamp to a day, week or month in a time zone, read by a second source whose own query sets no zone or another one, answered the right value live and a wrong one once its table was built: a Paris day came back as UTC midnight, a day early, and a week or month as much as a whole period early, with no warning. So did a stored day that reached a table through a join, an `inline=` join (also through a dimension of the source that reads it), or a `.sql()` source. Such a query is now answered live, whatever the table's `freshness.fallback`, and its `path` says why (`TIME_ZONE` when a source reads the day in another zone). A query that does not read the day is still answered from the table, and so is one that reads it in the zone it was cut in, except that a day which came through a join is read from the table only when the source that stores it is in that zone too.

**What to do:**

- **To keep the stored table's speed,** set the same zone in the source that reads the day: `source: by_day is visits -> { timezone: 'Europe/Paris'; group_by: visit_day }`.
- **If an `#(extract)` reads such a day,** its copy may hold wrong days, and stays as it is until its next build. That build now fails with `no stored table answers its query`, because an extract never reads the origin past a stored table. Set the zone as above, then run a materialization with `{"forceRefresh": true}`.
- **This change needs no rebuild.** No table's address or content changes.
- **One related case is not fixed here.** A `#(materialize)` source that extends a base and inherits a day from it (`source: visits is zoned_base extend { … }`), read by another `#(materialize)` source built in a different time zone, can still store days cut in the first source's zone. Set the same `timezone:` on both sources, then run a materialization with `{"forceRefresh": true}`.
- **Copies made outside Publisher** (an export, a cached result, a downstream load) from such an answer are wrong and need taking again.
