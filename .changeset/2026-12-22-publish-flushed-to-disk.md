---
"@malloy-publisher/server": patch
---

A published version is flushed to disk before the publish answers

A publish now flushes the version's files and folders to disk before it commits the version, so a power loss or a host crash just after a publish answered no longer leaves a version with missing or shortened files. A flush that fails, on a disk error or a full disk, fails the publish with nothing committed. A publish of a package with thousands of files takes longer; the added time depends on the disk.
