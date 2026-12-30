---
section: clients
breaking: yes
situation: `syncs` in a request that writes an environment, a connection or a storage destination
before: a write stores an environment's `syncs`, and a read returns them without their secrets
after: a write that carries the field answers 400, and no read returns it. The admin API no longer refuses a write to a schema because a sync is named for it (409 `SCHEMA_IS_DESTINATION`)
action: remove `syncs` from every write, also from one that sends back what 0.32.x returned
check: Search the requests your host sends for `syncs`, an empty list or a null included.
---
