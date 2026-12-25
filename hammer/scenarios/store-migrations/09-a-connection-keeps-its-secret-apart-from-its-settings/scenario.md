---
id: settings-and-secrets
tags: store-migrations, v1-columns
package: v1s
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# A connection's settings are stored without its password, which is kept apart

Every connection write also writes its storage-owned `settings` without its
secrets, and puts each secret in the `secrets` table, named by `secret_ref`
(migration 0028). The settings name the secret's fields and never a value, so
the checks look for the password itself, not the word. `config` is still
written whole, for the release before.

## Publisher

## Model v1s.malloy

```malloy
source: answer is orders_pg.sql("SELECT 1 as n")
```

## Stop

## Rows the connection's settings and its secret

```sql
SELECT c.name,
       c.secret_ref IS NOT NULL AS has_secret,
       CAST(c.settings AS VARCHAR) LIKE '%${pg.password}%' AS password_in_settings,
       CAST(c.settings AS VARCHAR) LIKE '%host%' AS host_in_settings,
       (SELECT count(*) FROM secrets s
        WHERE s.ref = c.secret_ref
          AND s.ciphertext LIKE '%${pg.password}%') AS secrets_with_password,
       CAST(c.config AS VARCHAR) LIKE '%${pg.password}%' AS password_in_config
FROM connections c WHERE c.name = 'orders_pg'
```

Expect:

| name      | has_secret | password_in_settings | host_in_settings | secrets_with_password | password_in_config |
| --------- | ---------- | -------------------- | ---------------- | --------------------- | ------------------ |
| orders_pg | true       | false                | true             | 1                     | true               |
