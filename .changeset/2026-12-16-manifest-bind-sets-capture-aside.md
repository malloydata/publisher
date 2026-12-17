---
"@malloy-publisher/server": patch
---

A manifest bind sets a version's captured contract aside at once

**[fix] A version published standalone and then bound to a host's manifest is the host's from the bind.** A bind, or a placement of a version already published, that named a `manifestLocation` and no `contractLocation` bound the copy in place, so it went on being checked against the contract this server captured at its publish until its next load (a reload, an eviction, a restart), when `load-contract-absent` (`capture_set_aside`) appeared. Until then `GET …/contract` answered 404 while checks ran against the capture, a retyped column was held to its captured type, and replicas could differ. The bind now loads the version again, live, and serves that copy, so `/status` reports `capture_set_aside` when the bind answers; such a bind takes as long as a package load. Each replica does so when the host sends it the bind. The stored capture is kept. A load that fails there (refused for memory, a model that no longer compiles) leaves the copy bound in place, as before, logged with its `code`; the bind answers as it did, never a new refusal. **Who is affected:** hosts that bind a manifest to a version published standalone without naming a `contractLocation`. **What to do:** send `contractLocation` on the bind to keep the version checked. See [docs/inputs.md](docs/inputs.md) and [docs/upgrading-to-0.27.md](docs/upgrading-to-0.27.md).

## Upgrading

### API clients and hosts

| Situation | Before | After | What to do |
| --- | --- | --- | --- |
| A manifest bind (`PUT …/versions/{v}/manifest`), or a placement of a version already published, naming a `manifestLocation` and no `contractLocation`, on a version whose copy is held to a contract this server captured (published standalone, then bound) | Bound in place and still checked against the capture until the version's next load (a reload, an eviction, a restart), which reported `load-contract-absent` (`capture_set_aside`); until then `GET …/contract` answered 404 while the copy was checked against the capture, and replicas could differ | The bind (or placement) loads the version again, live, and serves that copy: `/status` reports `load-contract-absent` (`capture_set_aside`) when it answers, and a retyped column reads as it is now. Only the replica the bind reaches does so: a replica agrees once the host sends the bind to it, and one whose load again fails keeps the capture until its next load. The stored capture is kept. A load that fails (`503` for memory, a model that no longer compiles) leaves the copy bound in place, as in 0.26.x, logged with its `code`; the bind answers as before, never a new refusal. Such a bind now takes as long as a package load | Send `contractLocation` on the bind to keep the version checked |

### Check before you upgrade

- If a host binds a manifest to a version published standalone without naming a
  `contractLocation`, expect `load-contract-absent` (`capture_set_aside`) on `/status` as the bind
  answers, and the bind to take as long as a package load; send `contractLocation` to keep it
  checked.
