---
"@malloy-publisher/server": patch
---

A delete that stopped part-way says to repeat it

A package or environment delete that could not reclaim everything it owns answers 503 `DELETE_INCOMPLETE`, and repeating the same delete completes it once the table drop or running build it waited on clears. Its answer said `retry: "none"`, and its MCP hint said retrying fails the same way. It now says `retry: "same_target"`, and the hint says the delete stopped part-way and repeating it completes it.
