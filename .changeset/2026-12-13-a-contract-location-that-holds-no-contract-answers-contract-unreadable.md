---
"@malloy-publisher/server": patch
---

A `contractLocation` that holds no contract answers 400 with `reason: CONTRACT_UNREADABLE`

**Who is affected:** a host that names a `contractLocation` on a placement (publish), a manifest bind (`PUT …/versions/{v}/manifest`) or a reload (`?reload=true&contractLocation=`). When nothing is at the location, it is over the size limit, or what is there is not a contract, the 400 now carries `reason: "CONTRACT_UNREADABLE"`, so a host can start recovery without matching message text: nothing the request names is recorded, so fix the location and send again, or, when the version's recorded location can no longer be read either, run the capture load (`?reload=true&strict=true`) and name the contract it returns. The status and the messages are unchanged. Any other read failure (a permission denial, a timeout) is still a 500, and a malformed location, or one outside the allowed roots, still a 400 with no reason.
