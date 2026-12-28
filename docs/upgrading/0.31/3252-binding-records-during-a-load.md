---
section: clients
breaking: yes
situation: Newer binding records arrive while a version loads, three times in a row
before: 409 `COMPILE_SUPERSEDED`; the request is sent again
after: the load ends as usual and takes the newest record. `COMPILE_SUPERSEDED` is no longer sent
action: remove the code that handles `COMPILE_SUPERSEDED`
check: Find code that branches on `COMPILE_SUPERSEDED`.
---
