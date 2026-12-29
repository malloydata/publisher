---
section: clients
breaking: yes
situation: A publish, manifest bind or reload that names a contract written by a later release, in a `formatVersion` that this server does not read, as after a rollback, or one with an input that it cannot read
before: accepted. What cannot be read is served live and unchecked, with the warning `load-contract-unreadable`
after: 424 `CONTRACT_UNREADABLE` with `detail.reason` `format_unsupported`, and nothing changes
action: name a contract in a format that the server reads
---
