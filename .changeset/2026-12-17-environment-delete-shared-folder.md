---
"@malloy-publisher/server": minor
---

BREAKING: deleting an environment whose folder another environment shares is refused

**[breaking] An environment delete whose folder is also another registered environment's answers 409 `ENVIRONMENT_FOLDER_SHARED`, and removes nothing.** Environments are registered as spelled in 0.27 (their folding is revisited for 0.28), and `publisher.config.json` may declare two whose names differ only in letter case (`Prod` and `prod`, which already log `ENVIRONMENT_NAME_CASE_VARIANT` at startup). On a case-insensitive file system, macOS's and Windows's default, the two share one folder, so in 0.26.x deleting one removed the other's files and left it registered with its folder gone. The delete now fails closed instead of deleting only the row and leaving the folder, which would still have removed each package's folder as the packages were deleted. Two folders count as one when they are one directory on disk, so a symbolic link between them is refused too, and so is a delete of an environment whose folder holds another's, or lies inside it.

**Who is affected:** deployments on macOS or Windows whose config declares such a pair. Remove one of the two from `publisher.config.json` and restart, or rename one so the names differ in more than case. See [docs/upgrading-to-0.27.md](../docs/upgrading-to-0.27.md#2-api-clients-and-hosts).
