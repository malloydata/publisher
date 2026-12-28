---
"@malloy-publisher/server": patch
---

A start leaves the store's encrypted secrets encrypted

0.32.0 encrypts connection, storage destination and sync secrets in the store. After a rollback from it, a start with `store.secretsKey` set wrote every one of them back as plaintext. It now leaves them as they are and reads them with the key. A new or changed entry is still written as plaintext, as before. To write every secret back as plaintext, set the key as `store.secretsKeyPrevious`, unset `store.secretsKey` and start once. While the key rotates, keep the old one as `store.secretsKeyPrevious`: a start warns how many entries still need it, and your backups need it too.
