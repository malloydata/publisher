---
section: clients
breaking: no
situation: A query routed to a stored table whose source inherits a `where:` from a base whose file the queried file does not import, or from one in its own file
before: 403 `INHERITED_FILTER_UNVERIFIED` (`unresolved_declaration`), though live answers it
after: checked again and answered live, or refused as live refuses it. The path report's `reason` is the new `ACCESS_UNPROVEN`, with `declineCode` `rollup_access_unproven`, `view_access_unproven`, `query_access_unproven` or `served_copy_access_unproven`. An index query (`queryClass: index`) and a table with `freshness.fallback="refuse"` keep the 403
action: a client that forwards only the `reason` values it knows adds `ACCESS_UNPROVEN`
---
