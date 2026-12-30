---
section: operators
breaking: yes
situation: `store.secretsKey` is set
before: the store holds secrets as plaintext, and a server that cannot encrypt them starts
after: each start encrypts the stored secrets under the key. If that fails, the server does not become ready, and prints `PUBLISHER_STORE_SECRETS_NOT_SEALED`. A malformed key stops the start too. A valid key that is not the right one does not: only a connection or storage destination whose secret it cannot open fails, with 424 `CONNECTION_SECRET_UNREADABLE`, until the right key is set, as `store.secretsKeyPrevious` when you replace a key. An entry named by `store_entry_not_settled` can still hold plaintext. Without a key secrets stay plaintext, and each start warns `store_secrets_plaintext` while the store holds any
action: set the key and start. If the start fails with `PUBLISHER_STORE_SECRETS_NOT_SEALED`, mend the cause, such as a full disk, and start again: nothing that was encrypted is lost. On Postgres the message holds the SQLSTATE; for `publisher.db`, look first at the free space and the permissions of the server root. Then make new credentials and revoke the old ones: `publisher.db` or the Postgres database can still hold the old plaintext in space it has freed, and old files and backups hold it too. Delete those backups and `.unusable/` once you will not go back below 0.31.3 ([secrets at rest](../../local-state.md#secrets-at-rest))
check: Decide where the key is kept, outside the server root and its backups, and set `store.secretsKey`.
---
