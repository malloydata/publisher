---
"@malloy-publisher/server": patch
---

A capture load returns a version's own contract, so a host can backfill it

**Who is affected:** a host backfilling input contracts with the capture load (`?reload=true&strict=true`). A version this server published standalone captured and stored its own contract at its first load, so its capture load answered 400 "already has a contract" and a host could never obtain it. It now answers the stored contract, in both forms, writing and recompiling nothing; each copy answers its own capture, so a host keeps one and sends it to every copy as `contractLocation`. A version whose recorded `contractLocation` can no longer be read now runs its capture load, as documented, answering the copy's stored capture unchanged when it has one. A capture its own findings refuse (`load-input-type-unchecked`) answers 424 `INPUTS_REFUSED` with those findings in `inputFindings`, in place of a generic server error. As before, a dry-run publish (`?dryRun=true`) with no `contractLocation` is another way to obtain a version's contract.
