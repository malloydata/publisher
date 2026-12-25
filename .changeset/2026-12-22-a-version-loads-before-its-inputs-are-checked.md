---
"@malloy-publisher/server": minor
---

A published version answers as soon as it loads, and its tables are checked for drift in the background

**[breaking] A load no longer checks a version's tables before the first answer.** A published version compiles from its input contract, so its load needs nothing from the warehouse. The check that holds each table to that contract now runs after the load, compiles no model, and stores what it found for the version. Drift already found is refused from the first answer after a restart. Drift that began while the version was not loaded can answer until the check ends. **What to do:** to refuse new drift before a query runs, reload the version (`GET …/packages/{packageName}?reload=true`) or call `POST …/versions/{versionId}/checks` first; each answers once the check ends.

- A reload of a published version checks its tables for drift and answers after the check. As before, it does not pick up a new column: publish a new version to use one.
- Editing a connection checks every loaded version that reads it.
- A check that could not read every table runs again, less often each time, until it finishes.
- A load of a published version no longer describes its extracts at their origins. The same check does, and an extract refused before a restart is refused after it. The check also reports a column missing or retyped in an extract's stored table.

See [docs/inputs.md](docs/inputs.md#4-the-binding-check).
