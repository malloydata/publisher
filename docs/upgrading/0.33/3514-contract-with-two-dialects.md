---
section: clients
breaking: yes
situation: An input contract that gives one connection two kinds of database, as a host can send one with `contractLocation`, or a release before 0.33.0 may have left one
before: the kind of the last input counts, and the version is compiled for it
after: the contract is refused, 424 `CONTRACT_UNREADABLE`, with the connection's name. No source of the version answers, also none on another connection
action: publish a new version, or name a right contract with a reload (`contractLocation`)
---
