---
"@malloy-publisher/server": patch
---

A values index that failed to rebuild now waits out its backoff even when new data binds

**Who is affected:** packages with an `#(index)` dimension over bound data (an `#(extract)` generation or a stored table), whose search index rebuild has been failing. Each bind that reached an indexed dimension used to start another rebuild at once, before the failed rebuild's cool-down was up. It now leaves the rebuild to the cool-down: value search serves the older values for the rest of the cool-down (up to about an hour), and the newly bound values appear once the cool-down is over and a search starts the rebuild, when that rebuild lands.
