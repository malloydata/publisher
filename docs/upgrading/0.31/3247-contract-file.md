---
section: clients
breaking: yes
situation: `GET …/versions/{versionId}/contract`
before: the contract at the location that the host recorded, read at each request, or this server's own capture for a version that no host owns
after: the whole contract that this server keeps, for a host's version too, with `contractFile`, `contractHash` and `capturedAt`. A contract that a host named but that lacks something the version reads is answered completed, with `origin` `captured`. A 404 has `missingInputs`, and can come from a version that answers queries
action: store `contractFile` as it is and name it with its `contractHash`. Do not read a 404 as a version that is down
---
