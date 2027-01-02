---
"@malloy-publisher/server": patch
---

A start no longer sets aside a store that was put back after a set-aside stopped half way

A set-aside under `store.onUnusable: recreate` that stopped part way (a full disk, a kill) left its journal, and the next start finished the move over whatever `publisher.db` was there, under either setting. A good store that an operator had restored in between was moved into `.unusable/`, over the damaged copy, and the server started on an empty store (#3551).

The journal now names the files that failed, and a start finishes the move only for those. When it finds another `publisher.db` or `.wal` in their place it moves nothing and fails startup, naming the journal: put back or discard what is in `.unusable/<time>/` and `publisher_data/.unusable/<time>/`, delete the journal, and start again. A journal written by an older release names no file and is finished as before.
