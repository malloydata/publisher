---
"@malloy-publisher/server": minor
---

A build plan's `annotationFields` carries a list-valued key as a list

**[breaking for hosts] `BuildPlanSource.annotationFields` values are now a string or an array of strings, in both the v0 and the v1 API.** A key written as a list, such as `merge_key=["order_id","region"]`, appears as `["order_id","region"]`; before, a list-valued key was left out of the map. `name`, `refresh` and the `freshness.*` keys, the ones a control plane reads, are always strings: a list written on `name` or `refresh` is left out.

**Who is affected:** a host or client that parses `annotationFields` as a map of strings (a generated `Map<String, String>`). It fails to parse a plan whose source declares a list. **What to do:** regenerate the client from the updated spec, or accept a string or a list for each value.
