---
"@malloy-publisher/server": patch
---

A query that groups or orders by an array query reads live rather than from a collated stored copy

The check that decides whether a stored copy may answer a query did not look inside an array
query's pipeline, so it could read a grouping or ordering by one as comparing no string and admit
a stored copy whose collation differs from the warehouse's. Such a query now answers live, as a
gate that reads an array query already did. Nothing to do.
