---
"@malloy-publisher/server": patch
---

Extending a source whose join carries its own filter answers

A query that extends a published source (`run: sales extend { dimension: … } -> …`, or a source it declares that way) was refused with a 403, `INHERITED_FILTER_UNVERIFIED` (`unresolved_declaration`), when a source it joins carries its own `where:` and the served file does not import that joined source. A plain query of the same source answered. The extend now answers too, on `/query`, `/compile` and MCP, with the joined source's `where:` applied as in the plain query. One whose text changes the joined source is still refused.

A source declared in query text over a query's output (`source: s is sales -> { … }`) that drops the field a row filter reads is still a 403. Its message, and the MCP suggestion with it, now says to write the steps as one query when every given the filter reads was sent, instead of suggesting the givens.
