---
"@malloy-publisher/server": minor
---

BREAKING: a published version's files are verified against the manifest it was published with

**[breaking] A version's files are now checked, file by file, each time they are written to disk again.** Publishing a version records each of its files' path, size and sha256 with the version (migration 0031, `versions.files`). Publishing the same version again, or fetching its missing files again from where it was published, compares the files with that record. A difference refuses it: a second publish answers `VERSION_CONFLICT` naming the files, and a restore records `hash_mismatch` and serves nothing, as a changed content hash already did. A version published before 0.28.0 has no record; it takes one, without any check, the first time its files are written again. See [docs/upgrading-to-0.28.md](docs/upgrading-to-0.28.md).
