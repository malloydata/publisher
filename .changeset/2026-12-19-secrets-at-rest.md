---
"@malloy-publisher/server": patch
---

Encrypted connection secrets in the store are read (step 1 of encryption at rest)

`PUBLISHER_STORE_SECRETS_KEY` (the `store.secretsKey` setting, 32 random bytes as hex or base64) and `PUBLISHER_STORE_SECRETS_KEY_PREVIOUS` are new. With either set, a connection, storage destination or sync secret a later release encrypted (AES-256-GCM, bound to its table, row and field) is decrypted when read. This release writes every secret as plaintext, and its boot writes any encrypted value back as plaintext, so its store still opens on the release before it. 0.32.0 encrypts on write; reading comes first, so that a rollback from it is safe. A secret no configured key opens fails only its connection or storage destination, which its packages report in `loadErrors`, naming the connection, the field and the setting, never the value; a sync whose secret no key opens reads as having none, and an edit that sends it no new secret keeps the stored one. A write that sends an encrypted value no key opens, or any value starting with `$pubsec$` that is not one, answers 400. Unset, nothing changes. See [docs/local-state.md](docs/local-state.md#secrets-at-rest).
