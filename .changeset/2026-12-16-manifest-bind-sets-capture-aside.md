---
"@malloy-publisher/server": patch
---

A manifest bind sets a version's captured contract aside at once

**[fix] A version published standalone and then bound to a host's manifest is the host's from the bind.** A bind that named a `manifestLocation` and no `contractLocation` bound the copy in place, so it went on being checked against the contract this server captured at its publish until its next load (a reload, an eviction, a restart), when `load-contract-absent` (`capture_set_aside`) appeared. Until then `GET …/contract` answered 404 while checks ran against the capture, a retyped column was held to its captured type, and replicas could differ. The bind now loads the version again, live, and serves that copy, so `/status` reports `capture_set_aside` when the bind answers. The stored capture is kept. A load that fails there (refused for memory, a model that no longer compiles) leaves the copy bound in place, as before, logged with its `code`; the bind answers as it did, never a new refusal. **Who is affected:** hosts that bind a manifest to a version published standalone without naming a `contractLocation`. **What to do:** send `contractLocation` on the bind to keep the version checked. See [docs/inputs.md](docs/inputs.md) and [docs/upgrading-to-0.27.md](docs/upgrading-to-0.27.md).
