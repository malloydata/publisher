---
"@malloy-publisher/server": patch
---

A build plan that leaves out the package's extracts now says so

When a server loaded a published version while an extract's destination could not be opened, `GET …/build-plan` answered a plan that left the extracts out, with nothing to say so. The plan now carries `extractsUnplanned: true` in that state, beside the stored tables' part, and a package whose only tables are extracts answers an empty plan with the mark. Reading the plan starts no planning: a query on an extract of the package, or a run that builds the package, plans the extracts again, and once a planning lands the plan is whole and the field is absent. A reader that ignores the field sees the plan as before. A standalone materialization run is not changed.
