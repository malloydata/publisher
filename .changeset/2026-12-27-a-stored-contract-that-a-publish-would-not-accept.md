---
"@malloy-publisher/server": minor
---

A stored contract whose text a publish would not accept is no longer handed out

`GET …/versions/{versionId}/contract` answers 404 for a stored contract whose own text does not pass the check that a publish makes of it, and a reload with `strict=true` answers 400. The version itself goes on answering queries.

**Migration:** publish the package as a new version. If that is refused, its answer says what to change. Do not read this 404 as a version that is down.
