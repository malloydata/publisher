---
date: 2026-12-20
---

2026-12-20: Rollback safety: a reviewer checks every stored-state change for rollback safety, and
the upgrade gate also runs the previous release on the data the new one wrote (#2921), with a
`Rollback floor:` line where a change raises it.
