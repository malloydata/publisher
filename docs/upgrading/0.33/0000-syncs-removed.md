---
section: operators
breaking: yes
situation: `syncs` in `publisher.config.json`, or in a request that writes an environment, a connection or a storage destination
before: an environment stores its `syncs` and their secrets, and a read returns them without the secrets. No sync ever pulled a row
after: the field is gone. A server whose settings file carries it does not become ready, and a write that carries it answers 400. The first start deletes every stored sync and its secrets, and 0.32.x does not bring them back. The admin API no longer refuses a write to a schema because a sync is named for it (409 `SCHEMA_IS_DESTINATION`)
action: remove `syncs` from the settings file and from every write. Keep a copy of any secret you still need, since no read ever returned one
check: Search `publisher.config.json` and the requests your host sends for `syncs`, an empty list included.
---
