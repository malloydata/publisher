---
"@malloy-publisher/server": patch
---

A remote path with a `.` or `..` segment is refused on a networked DuckDB connection

DuckDB's allow-list and a storage secret's scope compare a remote path as written, and the object store resolves `.` and `..` after. So `az://…/dir/../other/x.parquet`, `s3://bucket/dir/../other/` or an `https://` URL like them passed a check for `…/dir/` and read outside it. A statement on a networked DuckDB connection that names such a path as a literal, percent-encoded or not, is now refused before it runs. The check reads literal paths only: a path assembled at run time (concatenation, `chr(46)`, `replace()`) still reaches DuckDB, so the boundary for a remote read remains the credential's own scope (the SAS, IAM policy or role assignment); see [docs/security-posture.md](docs/security-posture.md). A configured storage location or secret scope with one is refused, and an Azure attachment whose `sasUrl` or `fileUrl` has one creates no secret, with a warning. Name the directory without the segment.
