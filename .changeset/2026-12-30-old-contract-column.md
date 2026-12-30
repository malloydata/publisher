---
"@malloy-publisher/server": minor
---

`GET …/versions/{versionId}/contract` answers 404, not an older capture, when the contract file that a host named is incomplete and can no longer be read (#3511)

This is a version that no host owns, whose `contractLocation` names a file that lacks something the version reads. If that file is gone, put it back, or name a complete contract with a reload. To have Publisher capture one, publish the package under a new version. A load of such a version was already refused, so nothing changes for its queries.

Publisher now reads a version's contract from one column of `publisher.db`, and each start moves there what an older release wrote. No version is captured again. The first start on this release takes longer on a store with many versions: about half a minute for 20,000. A rollback to 0.32.x finds every contract.
