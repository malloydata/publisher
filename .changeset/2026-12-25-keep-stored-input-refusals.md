---
"@malloy-publisher/server": patch
---

A version loaded without its contract no longer clears the refusals stored for it

When a version's contract could not be read, the version loaded unchecked, and its check then replaced the stored result of the last real check with an empty one. The next load that had the contract again answered from a changed table until its own check ended. The stored result is now kept, and that load refuses from its first answer.
