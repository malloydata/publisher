---
section: operators
breaking: yes
situation: `store.secretsKey` is set
before: the store holds secrets as plaintext, and a server that cannot encrypt them starts
after: each start encrypts every stored secret under the key. A server that cannot does not become ready, and prints `PUBLISHER_STORE_SECRETS_NOT_SEALED`. Without a key secrets stay plaintext, and each start warns `store_secrets_plaintext`
action: set the key and start. Then make new credentials and revoke the old ones, since old files and backups still hold them. Delete those backups and `.unusable/` ([secrets at rest](../../local-state.md#secrets-at-rest))
check: Decide where the key is kept, outside the server root and its backups, and set `store.secretsKey`.
---
