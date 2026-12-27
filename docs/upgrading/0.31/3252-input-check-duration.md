---
section: operators
breaking: no
situation: A dashboard or an alert on `publisher_input_check_duration_seconds`
before: one record for all the inputs of a version, with `trigger="load"` for the check that a publish or a placement waited for, and `recheck` for any other
after: one record for each connection that a check reads, always with `trigger="recheck"`. A publish reads its tables as part of its own work, and records none. A connection that several versions read is checked once for all of them
action: remove `trigger="load"` from the query
---
