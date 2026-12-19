---
"@malloy-publisher/server": patch
---

A crash during a publish no longer keeps the old package description

**[fix] A package's description is now written in the same transaction as the version that sets it (pre-existing, 0.18.10 and earlier).** A publish that sent a `description`, or that was a package's first version (which clears a description synced from an old unversioned tree), wrote it in a second statement after the version committed. A process killed between the two left the new version committed beside the old description until the same publish was sent again. The version and the description now commit together or not at all. Nothing changes for a caller: the request, the response and the description a successful publish leaves are the same, and a delete of the package that lands after the commit still wins (the description is never written to a package row that is gone).
