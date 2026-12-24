---
"@malloy-publisher/server": patch
---

`GET /status` reports each version's `contentHash`

Each version's entry on `GET /status`, and `GET …/packages/{packageName}/status` for a version, now carries `contentHash`, the SHA-256 over the version's files that a `PackageVersion` already has. For a loaded version it is the hash of the copy in memory, so a host can tell which content a replica serves after a version was deleted and published again under the same number. It is absent for a version still being published and for a package without versions.
