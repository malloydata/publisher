---
section: clients
breaking: yes
situation: MCP `get_context`'s package listing, when a package serves an older model or is still loading
before: a warning names it
after: the listing reads the database, and a warning names each package whose last compile failed or could not read its database, or that never published
action: call `get_status`; its `loadErrors` lists a stale package
---
