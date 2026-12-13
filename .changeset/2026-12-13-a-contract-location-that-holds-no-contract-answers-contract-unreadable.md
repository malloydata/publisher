---
"@malloy-publisher/server": patch
---

A `contractLocation` that holds no contract answers 400 with `reason: CONTRACT_UNREADABLE`

**Who is affected:** a host that names a `contractLocation` on a placement (publish), a manifest bind (`PUT …/versions/{v}/manifest`) or a reload (`?reload=true&contractLocation=`). When nothing is at the location, it is over the size limit, or what is there is not a contract, the 400 now carries `reason: "CONTRACT_UNREADABLE"`, so a host can start recovery (clear its record, capture again, send the new location) without matching message text. The status and the messages are unchanged. A malformed location, or one outside the allowed roots, is still a 400 with no reason.
