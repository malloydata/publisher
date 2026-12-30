<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# pipelines

## Purpose

What a `#(pipeline)` source's credential holds: today, only which of its
values is a secret and which is a name. The design is
[`docs/ingest-design.md`](../../../../../docs/ingest-design.md).

It does not store a credential, read a declaration, or start the dlt child
(`service/ingest/`).

## Interface

**Public files:** `credential_auth.ts`.

- [`credential_auth.ts`](./credential_auth.ts): `isNameOnly`, whether a set
  secret is only a name. Called by `service/ingest/child_protocol.ts`, which
  refuses an event that holds a secret and lets one hold a name.

## Domain model

**A name, not a secret.** An OAuth2 `clientId`, and a `username` beside a
`password`, may appear in a row or a path. A `username` alone is a secret,
since some APIs take the key there.

## Architecture

| File                                         | Holds        |
| -------------------------------------------- | ------------ |
| [`credential_auth.ts`](./credential_auth.ts) | `isNameOnly` |

**Persistence and concurrency.** None: a pure function.

**Dependencies in:** none.

**Dependencies out:** `service/ingest/`.

## Where to start reading

1. [`credential_auth.ts`](./credential_auth.ts).
