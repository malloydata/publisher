---
"@malloy-publisher/server": minor
---

Secrets are encrypted in the store when `store.secretsKey` is set, and each is stored once

With `store.secretsKey` set, every secret of a connection, storage destination or sync is encrypted when it is
written, and each start encrypts what the store still holds as plaintext. Without a key nothing changes, except
that each start warns `store_secrets_plaintext`. The settings keep their names and defaults.

After the first start with a key, make new credentials and revoke the old ones, since old files and backups
still hold them. Delete those backups and `.unusable/`.

**[breaking] With a key set, a server that cannot encrypt the stored secrets does not start.** It prints
`PUBLISHER_STORE_SECRETS_NOT_SEALED` with the cause. Fix the cause that it names, such as a full disk, and
start again. A malformed key stops the start too, with an error that names the setting. A valid key that is not
the right one does not: the entries it cannot open fail alone. To replace a key, set the old one as
`store.secretsKeyPrevious` for one start.

**[breaking] An entry that was stored as two copies that differ keeps one.** This happens only where 0.26.1 or
earlier changed a connection or storage destination after a rollback. The `config` copy is used if it has every
secret field, else `settings`, and the start warns `store_entry_copies_differed`. Look for the start warning of
0.31.3 before you upgrade, and send the entry again with its secrets. A password that was cleared after such a
rollback is still in `settings`, so it is kept, and only 0.32.0 warns of it: send the entry again to clear it. An entry that cannot be read is named by
`store_entry_not_settled` and fails alone.

**[breaking] 0.30.x and older refuse the store with `PUBLISHER_STORE_TOO_NEW`.** Roll back only to 0.31.3 or
later, with the same `store.secretsKey`. Under `store.onUnusable: recreate`, 0.30.x and 0.29.x start with an
empty store instead, and a second such rollback deletes the one set aside first: copy `.unusable/<time>/`
elsewhere before starting 0.32.0 again.
