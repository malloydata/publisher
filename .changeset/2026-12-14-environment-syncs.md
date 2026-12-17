---
"@malloy-publisher/server": patch
---

An environment can declare `syncs`: dlt sources with settings and write-only secrets, and Publisher creates each sync's schema

`publisher.config.json`'s environment, and an environment `POST` or `PATCH`, take `syncs`, a sibling of `connections`. Each sync has a `name`, which is the lake schema its streams land in, a `source`, a `package` that owns it (required; nothing reads it yet), `settings` and `secrets` under any key names. They are stored apart from every connection's configuration, and their secrets are rows of the store's `secrets` table, as a connection's are. A read returns each sync without its `secrets` and names the set ones in `withheldFields`. A `connections` or `storageDestinations` entry that carries `syncs` is refused with a 400, and `settings` may not hold a credential (a value under a key that names a secret, a string under a key that contains one, or a string a redaction pass would mask) or a URL with a query string, userinfo or fragment: put it in `secrets`. In a push an entry merges into its stored sync as a connection entry does, secrets included: leaving `secrets` out keeps them, sending a key replaces it, sending it empty clears it, and removing a sync, which is always accepted, deletes its secrets and leaves its tables. As for a connection, write access to a sync is as good as read access to its secrets, so gate sync writes as tightly as credential reads. `secrets` joins the field names Publisher masks in its logs.

When a storage destination writes the catalog of a managed DuckLake connection that lists a sync in `readableSchemas`, Publisher creates the sync's schema as the environment loads and when a push adds the sync, before the managed connection attaches, and a push that adds a sync to a running environment re-opens its connections. An existing schema is never altered. A sync's `source` is `builtin:<name>`; a file source is refused until the hosted dlt child arrives. A sync that changes `source` starts with none of its stored secrets. This release stores syncs and runs none. See [docs/connections.md](docs/connections.md#syncs-syncs).

The store gains a `syncs` table (migration 0029).
