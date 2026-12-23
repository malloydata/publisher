---
section: clients
breaking: yes
situation: A source whose table drifted while its version was not loaded (a restart, an eviction)
before: a load checks the version's tables before its first answer, so the source answers 409 `SOURCE_REFUSED` from the first query
after: a version answers as soon as it loads, and its tables are checked in the background; drift found before the load is refused from the first answer, and newer drift can answer until that check ends
action: to refuse new drift before a query runs, reload the version (`GET …/packages/{packageName}?reload=true`) or call `POST …/versions/{versionId}/checks` first; each answers once the check ends
---
