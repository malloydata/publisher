---
"@malloy-publisher/server": patch
---

A `sqlSource` or `sqlTemporaryTable` statement the driver cannot cancel keeps its query slot until it settles

Since #2493, a timeout or a disconnect answers `sqlSource` and `sqlTemporaryTable` at once (`504`, or `499` in the access record) even where the driver cannot stop the statement, and the database runs on. The answer is unchanged, but the request now keeps its `PUBLISHER_QUERY_MAX_CONCURRENT` slot, and counts as in flight for the memory governor, until that database call settles, for at most twice `PUBLISHER_QUERY_TIMEOUT_MS` (twice the 5-minute default when the timeout is `0`): a call still unsettled then, such as one on a dead connection, is let go with a warning naming the route, dialect and elapsed time, so it cannot pin the pod at the cap or keep the memory governor's stuck exit from ever firing. Before, both were released at the answer, so the cap and the governor's stuck rule could not see work still running in the database.
