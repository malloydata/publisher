---
section: operators
breaking: yes
situation: An environment that has `syncs`, stored or in `publisher.config.json`
before: the environment stores its `syncs` and their secrets. No sync ever pulled a row
after: the field is gone. A server whose settings file carries it does not become ready. The first start deletes every stored sync and its secrets, and 0.32.x does not bring them back. The empty schemas that syncs created in a lake stay
action: before the first start of 0.33.0, remove `syncs` from the settings file and keep a copy of any secret you still need, since no read ever returned one
check: Search `publisher.config.json` for `syncs`, an empty list or a null included.
---
