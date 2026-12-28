---
"@malloy-publisher/server": patch
---

An extract built over a stored table that the run leaves alone is as old as that table

A standalone run of named sources that built an extract over a stored table it did not build again gave the extract the time of the run as its `dataAsOf`. The extract then looked newer than its data, so its freshness limit was measured from the wrong time. It now gets the age of the table it read, so some extracts newly count as stale, and one past its limit answers 409 `SOURCE_REFUSED`. An age that is already wrong stays until the extract is built again. See [#3276](https://github.com/malloydata/publisher/issues/3276).
