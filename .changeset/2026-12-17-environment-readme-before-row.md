---
"@malloy-publisher/server": patch
---

An environment's create stores its README as its description, however slowly the file reads

**[fix] An environment's README.md was read in the background, so a create could store the environment's row before the read finished.** The row then had no description, and the first reload afterwards wrote it and moved the row's revision, so a client holding the earlier revision met a spurious conflict. It showed only when storage was slow (a loaded runner). A create now waits for the read before it stores the row.
