---
section: clients
breaking: yes
situation: Clients that send a connection's `resource`
before: a `resource` or `withheldFields` sent in a request was stored with the connection
after: neither field is stored. `resource` is `readOnly`, and once the server loads the connection again its `resource` is the one derived from its name
action: stop sending `resource`, and do not rely on reading back one you sent
---
