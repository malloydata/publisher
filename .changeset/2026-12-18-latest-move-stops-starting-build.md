---
"@malloy-publisher/server": patch
---

A build of a version that stops being latest is cancelled, however late the move lands

Under `"materialization": { "scope": "package" }` only `latest` rebuilds the package's shared tables. A build of the old `latest` that was starting, or committing, when `latest` moved (a `PUT …/latest`, a promoting publish, or a schedule firing at that moment) could still rebuild those tables from the old version's definition and settle as a success, leaving the new `latest` to answer from live data until its next build. Such a build now settles `CANCELLED`.
