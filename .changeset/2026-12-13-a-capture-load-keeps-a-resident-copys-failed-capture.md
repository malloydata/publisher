---
"@malloy-publisher/server": patch
---

A capture load keeps a loaded copy's capture whose write failed, over a row left for other content

**Who is affected:** a host whose capture load (`?reload=true&strict=true`) of a standalone version was refused because the version's stored contract was captured from other content. The refusal said to load the version once; but when a copy of the version was already loaded here and had captured this content's contract, and only its write to the store had failed, no read loaded it again, so the advice never worked until a restart. The capture load now stores that copy's capture, strictly, and answers it. When the loaded copy captured nothing (its load could not read the store), the refusal now says it loads again only after a restart or an eviction, in place of advice that could not work.
