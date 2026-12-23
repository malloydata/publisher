---
section: operators
breaking: no
situation: Connection, storage destination and sync secrets, which 0.31.0 will be able to encrypt in the store
before: a secret in the store is plaintext, and an encrypted one cannot be read
after: with `store.secretsKey` set, an encrypted secret is read; every write is still plaintext, and nothing changes while the key is unset
action: none for 0.30.0. Before you upgrade to the release that encrypts, set `PUBLISHER_STORE_SECRETS_KEY` here first, so that a rollback to 0.30.0 can read what it wrote (see [secrets at rest](../../local-state.md#secrets-at-rest))
rollback: 0.29.x reads every secret 0.30.0 stored, since each is plaintext. If `publisher.config.json` names `store.secretsKey` or `store.secretsKeyPrevious`, remove them first: 0.29.x does not start on a config file with a key it does not know. The environment variables can stay.
---
