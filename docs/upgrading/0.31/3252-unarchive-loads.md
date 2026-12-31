---
section: clients
breaking: no
situation: Putting an archived version back in service (`PATCH …/versions/{version}` with `{"archived": false}`)
before: it answers at once, and the version loads on its next read, which waits for that
after: it loads the version first, then answers, so the request takes as long as a load. Seconds or more where the version's compiled models are not on this server's disk and are made again. A version that cannot be loaded is unarchived all the same: `200`, and `notLoadedReason` in its status says why it does not answer
action: give this request the time limit of a reload, and read `loaded` afterwards
---
