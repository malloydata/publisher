---
"@malloy-publisher/server": patch
---

A 403 from a package whose last reload failed says so

When a watched package's save fails to compile, the package keeps serving the model it compiled before, gates included. A query that old gate refused answered a plain `Access denied for source "x".`, and the failed reload showed only in the server log and in `/status` `loadErrors`. The 403 now adds that the package is answering from the model compiled before its last reload, when that reload failed, and that `loadErrors` (or `get_status`) has the error. The error itself is not repeated in the 403, and the refusal is unchanged: same status, same check.
