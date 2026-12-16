---
"@malloy-publisher/server": patch
---

Reloads, DuckLake pairing and the contract route: three narrow races and one mismatch closed

- **A reload answers `404` for a package deleted and registered again under its name while it ran**, as for a package still deleted, and leaves the new package as it was registered. Before, it installed the deleted package's files under the new package and bound the new package's manifest over them.
- **A DuckLake connection and a storage destination on one catalog pair when one leaves `metadataSchema` unset and the other names `public`**, where DuckLake keeps an unnamed catalog's metadata. A config naming the schema as the other does still wins, and two that match only as `public` still pair with neither, so no pairing that worked before changes.
- **`GET …/versions/{versionId}/contract` waits for a placement, manifest bind or reload of the version in flight**, and answers what it committed: never a `contractLocation` the request named and then put back when it failed, and never a stored capture judged by the row of a version deleted and published again under its id meanwhile.
