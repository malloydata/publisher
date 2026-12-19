---
"@malloy-publisher/server": patch
---

A full disk or a quota is answered naming it, not with the generic 500

**[fix] A publish or an environment create that runs out of space under the server root answers 500 naming `ENOSPC` (no space left on device) or `EDQUOT` (disk quota exceeded), the operation and the path, with the advice to free space and retry.** It answered `"Internal server error."` before, and the cause was only in the server log. The status is still 500, and nothing else changes: the server keeps serving, and the same publish succeeds once space returns. **What to do:** nothing.
