---
section: clients
breaking: no
situation: A `contractLocation` that is a signed `https://` link
before: not read: 0.30.1 refuses it, or ignores it when a `contractHash` comes with it
after: read once, when it is under an `https://` root of `contractLocationRoots` and has a `contractHash`. Any other link answers 424 `CONTRACT_LOCATION_NOT_ALLOWED`
action: to use links, add their `https://host/prefix` to `contractLocationRoots` on every server
rollback: 0.30.x does not read a signed link. A version whose contract was named by one is served live and unchecked there, with the warning `load-contract-unreadable`, until its host names a location that 0.30.x reads.
---
