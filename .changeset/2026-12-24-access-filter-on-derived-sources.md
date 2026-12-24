---
"@malloy-publisher/server": patch
---

An `#(access_filter)` is checked on the source it filters

The check that a row filter still reads the field it was written for now runs on the source the filter applies to, for a source the request derives with `->` and for one it joins. A join the request writes to an extended copy of a filtered source carries that source's filter, whichever alias it is written through. A query whose own text changes the field a filter reads is refused with a 403.

A source derived from a model source that is itself built on an extended query output, which was refused, now answers with the filter applied.
