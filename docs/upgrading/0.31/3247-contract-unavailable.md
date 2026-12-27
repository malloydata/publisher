---
section: clients
breaking: yes
situation: A `contractLocation` that cannot be read now, because of a timeout, the network or the storage
before: 500
after: 503 `CONTRACT_UNAVAILABLE`, with `detail.reason` `storage_unavailable`. Nothing changes. One that the storage refuses to give, as without the permission to read it, answers 424 `CONTRACT_UNREADABLE` with `detail.reason` `not_found`
action: send the request again after a 503. After a 424, let the server read the location, or name another
---
