---
"@malloy-publisher/server": patch
---

A build killed while it commits no longer leaves its tables behind

**[fix] A table that an interrupted build wrote at an author's `name=`, and that no committed build serves, is dropped.** A build killed (`SIGKILL`, out of memory) after its tables were written and before its manifest was committed is marked `FAILED` at the next start, as before. Its tables at a Publisher name were already dropped when its package next loaded or ran. A table at an author's `name=` was kept, so in a file-backed DuckDB or a warehouse it stayed with no owner when no later build wrote that name again: for example, after the source was removed or given another `name=`. That table is now dropped the same way. A table the previous good build serves under the same name is kept, and still serves, and so is an incremental table that the killed build was refreshing. A build killed earlier, while it was still building, keeps its tables at an author's `name=`, since it may never have written them. **What to do:** nothing; the next load of the package drops what such a build left.

Fixes #2207
