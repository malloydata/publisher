---
"@malloy-publisher/server": patch
---

A contract this release cannot decode no longer refuses a placement

A version's input contract is now read input by input. An input this release cannot decode (a field or kind from a later release, a malformed entry, an input named twice) compiles live, unchecked, and every other input is still held to the contract. A contract in a later format (`formatVersion` above this release's) compiles the whole version live. Both report the warning `load-contract-unreadable` on `/status` `inputFindings`; its detail names what was left out.

Before, a placement (publish), manifest bind, reload or dry run that named such a contract with `contractLocation` answered `400 CONTRACT_UNREADABLE`, so a contract format change, or a rollback across one, refused every placement on every worker, while the same contract recorded earlier compiled live. A stored contract with one unreadable input compiled the whole version unchecked; now only that input is.

`400 CONTRACT_UNREADABLE` is kept for a location that holds no contract: nothing there, over the size limit, not UTF-8 JSON, JSON that is not a contract (a build manifest, `{}`), or a contract whose declared type the check cannot declare. **What to do:** nothing to unblock; alert on `load-contract-unreadable` to catch a contract a worker cannot read. See [docs/inputs.md](https://github.com/malloydata/publisher/blob/main/docs/inputs.md#2-contracts).
