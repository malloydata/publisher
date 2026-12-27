<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# settings

## Purpose

The settings registry: every environment variable, command-line flag and `publisher.config.json` key
the server reads, each one entry, read with `settings.get("<key>")`. The reference is
[`docs/configuration.md`](../../../../docs/configuration.md); the design is Appendix C of
[`docs/publisher-v1.md`](../../../../docs/publisher-v1.md).

## Interface

**Public files:** `external.ts`, `index.ts`, `registry/provider_names.ts` and `retrieval_config.ts`.

- [`index.ts`](./index.ts): `settings`, the one way code reads a setting.
- [`external.ts`](./external.ts): `externalEnv` for the variables Publisher reads but does not own,
  and `referencedVariable` for a `${VAR}` the config file names.
- [`retrieval_config.ts`](./retrieval_config.ts): the `retrieval` block, validated as a whole.
- [`registry/provider_names.ts`](./registry/provider_names.ts): the LLM and embedding provider names.

ESLint refuses a `process.env` read anywhere in `src` outside this directory, the specs and the
test helpers.

## Domain model

A **setting** has a key, a kind (`launch`, `structured` or plain), a type, a default and, when
`secret`, no flag. The key derives every name: `PUBLISHER_` plus upper snake case for the variable,
kebab case for the flag. `aliases` keep a shipped name working, deprecated.

## Architecture

- [`registry/`](./registry): the entries, one file per area.
- [`settings.ts`](./settings.ts) loads one startup's sources; [`setting.ts`](./setting.ts) and
  [`types.ts`](./types.ts) type an entry; [`combinations.ts`](./combinations.ts) refuses settings
  that cannot be used together; [`errors.ts`](./errors.ts) names where a bad value came from.
- [`reference.ts`](./reference.ts) generates the docs table, `--help` and the startup line;
  `reference.spec.ts` fails while the checked-in table is stale.
- A leaf (layer 12) and a security path.

## Where to start reading

1. [`index.ts`](./index.ts)
2. [`registry/`](./registry), any one area
3. [`settings.ts`](./settings.ts)
