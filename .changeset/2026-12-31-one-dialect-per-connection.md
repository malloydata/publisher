---
"@malloy-publisher/server": minor
---

An input contract that gives one connection two kinds of database is refused with 424 `CONTRACT_UNREADABLE`, which names the connection (#3514)

A release before 0.33.0 can leave such a contract when it completes one after the connection became another kind of database. Until now the kind of the last input counted, and the version was compiled for it. Now no source of the version answers. Publish a new version, or name a right contract with a reload (`contractLocation`).

Publisher no longer adds an input to a contract on a connection that is another kind of database now. The input stays missing, and is read once the connection is set back.

A contract that Publisher captures now names each connection of the version once, with its kind of database (`connections`), also one that it reads no table on. A contract without the list is read as before and is not written again, and 0.32.x ignores the list.
