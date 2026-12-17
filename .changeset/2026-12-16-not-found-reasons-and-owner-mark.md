---
"@malloy-publisher/cli": patch
"@malloy-publisher/server": minor
---

A 404 names what is missing, and an extract's tables carry its package's owner mark

An existing deployment may notice two changes. [docs/upgrading-to-0.27.md](docs/upgrading-to-0.27.md) has each in full.

- **A version route answers `PACKAGE_NOT_FOUND` for a package the server doesn't hold,** where it answered `VERSION_NOT_FOUND`. It is still a `404`. Every `404` for a missing environment or package now carries `reason` `ENVIRONMENT_NOT_FOUND` or `PACKAGE_NOT_FOUND`, in the MCP tools' error answers too, and a malformed manifest `PUT` answers `400` with `reason` `INVALID_REQUEST`. An empty `gs://` or `s3://` prefix on a publish names the package, not the environment. A client that branches on `reason` handles both not-found reasons.
- **An admin write into an extract's tables is refused.** An extract build now marks its generation and head tables with the package's ownership mark, so an admin table `PUT` or load into one answers `409 TABLE_OWNED_ELSEWHERE`, even where the server doesn't know the table is a build's, such as on an admin-only process. Change the source and rebuild instead. A table an earlier release built stays writable until a later build marks or replaces it.
- **`malloy-pub materialize --wait`** on a package of extracts printed `materializes nothing` after a run that built them. It now says how many extracts the run built, and a run's built count leaves out entries it only carried forward.
