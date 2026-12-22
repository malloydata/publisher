---
"@malloy-publisher/server": minor
"@malloy-publisher/sdk": minor
---

A version no longer carries `gitCommitSha`

**[removed] `Version.gitCommitSha`.** The field was reserved and nothing ever recorded it, so it was
always `null`. It is gone from a version's response (`GET …/packages/{pkg}/versions` and
`…/versions/{versionId}`), from the `Version` schema in `api-doc.yaml` and the SDK's generated
types, and from the planned v1 spec (`api-doc.v1.yaml`). The Console's version menu no longer reads
it. `gitRef` and `location` stay.

**What to do.** A client that reads `gitCommitSha` from the v0 API (`api-doc.yaml`) or v1 now finds
the field absent instead of `null`: remove the read. A
TypeScript client built against the SDK's `Version` type fails to compile until it does.

**Rollback.** The `versions.git_commit_sha` column stays in `publisher.db`, so 0.28.x still opens
the store. 0.29.0 no longer reads or writes it, and its schema check accepts a store without it
(`RETIRED_COLUMNS`), so 0.29.x is a rollback target once 0.30.0 drops the column
([#2851](https://github.com/malloydata/publisher/issues/2851)).
