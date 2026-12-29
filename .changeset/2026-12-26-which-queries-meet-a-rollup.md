---
"@malloy-publisher/server": patch
---

A query's path says what kind of query met each rollup

Each rollup in `considered` carries `queryKind` (`through_join`, `extension`, `query_measure`, `named_views` or `no_view`) and `viewCount`, in the path report and in the access record. Count them to see which queries your rollups answer and which they do not. They hold no name and no text of a query, and change no answer.
