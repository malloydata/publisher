---
"@malloy-publisher/server": patch
---

`GET …/versions/{versionId}/contract` answers the input contract a server holds for a version

**Who is affected:** a host that keeps or backfills versions' input contracts. The new route `GET /api/v0/environments/{env}/packages/{pkg}/versions/{versionId}/contract` answers the contract this server holds for a published version, in both forms (`contractsMalloy`, `schema`), with `origin`: `host` when it is read from the `contractLocation` a host recorded for the version's content, `captured` when it is the version's own capture, stored here, for a version no host owns (a host-owned or manifest-bound version answers `host` or 404, never a stored capture). A recorded location that holds no contract falls back to the stored capture, as the capture load does, and the copy served then compiles live; any other failed read of it answers 500. With none it answers 404 with no `reason`; an unknown version answers 404 `VERSION_NOT_FOUND`. It loads, compiles and writes nothing, so reading it never captures: the capture load (`?reload=true&strict=true`) stays the way to capture one.
