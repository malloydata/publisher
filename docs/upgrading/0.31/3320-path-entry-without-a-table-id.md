---
section: clients
breaking: no
situation: A client generated from the API description, or one that reads `path.considered` of a query result or of an access record
before: every entry has a `tableId`, and a table that the package refused to build before its address was computed is not listed
after: such a table is listed as `skipped`, with `reason` `NOT_SERVED` and `code` `refused`, and its entry has no `tableId`: the field is optional in `QueryPathCandidate`
action: generate the client again, and accept an entry without a `tableId`. A client that checks responses against the older description rejects these answers
---
