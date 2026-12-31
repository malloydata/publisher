---
section: clients
breaking: yes
situation: An input contract that gives one connection two kinds of database, as a release before 0.33.0 can leave it when it completes a contract after the connection became another kind
before: the kind of the last input counts, and the version is compiled for it
after: the contract is refused, 424 `CONTRACT_UNREADABLE`, with the connection's name. No source of the version answers, also none on another connection
action: publish a new version, or name a right contract with a reload (`contractLocation`)
---
