---
section: operators
breaking: no
situation: Connection, storage destination and sync secrets, which 0.32.0 will be able to encrypt in the store
before: a secret in the store is plaintext, and an encrypted one cannot be read
after: with `store.secretsKey` set, an encrypted secret is read; every write is still plaintext, and nothing changes while the key is unset
action: none for 0.30.0. Before you upgrade to 0.32.0, which encrypts, upgrade to 0.31.3 and set `PUBLISHER_STORE_SECRETS_KEY` there: 0.31.3 is the oldest release that 0.32.0 can roll back to (see [secrets at rest](../../local-state.md#secrets-at-rest))
rollback: 0.29.x reads every secret 0.30.0 stored, since each is plaintext. If `publisher.config.json` names `store.secretsKey`, `store.secretsKeyPrevious` or `ducklake.newCatalogFormat`, remove them first, and the flag `--ducklake-new-catalog-format` from the start command: 0.29.x does not start with a key or a flag it does not know. The environment variables can stay.
---
