<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# deprecations

## Purpose

The deprecation register: every deprecated name, route, field, setting, annotation, manifest key and
log code Publisher still carries, what replaces it, when it goes, and how a use is counted.
[`docs/deprecations.md`](../../../../docs/deprecations.md) is generated from it.

## Interface

**Public files:** `deprecation_notes.ts` and `registry.ts`.

- [`registry.ts`](./registry.ts): `DEPRECATIONS`, the register, with `DeprecationId` and
  `DeprecatedFeature`. It imports only types, so it reads without loading the server.
- [`deprecation_notes.ts`](./deprecation_notes.ts): what code calls on a deprecated use:
  `noteDeprecated`, `deprecationWarning`, `setDeprecationHeaders`, `markDeprecated`,
  `recordDeprecatedFindings`.

## Domain model

An **entry** ([`types.ts`](./types.ts)) names the feature, its replacement, `deprecatedIn`,
`removeIn`, what it waits on (with dated slips), and its counter label, which dashboards read.

## Architecture

- [`expiry.ts`](./expiry.ts): which entries are due at a version; `expiry.spec.ts` fails once an
  entry is past its `removeIn`.
- [`deprecated_usage_metrics.ts`](./deprecated_usage_metrics.ts): `publisher_deprecated_usage_total{feature}`.
- [`reference.ts`](./reference.ts): the generated part of the docs.
- [`filter_deprecation.ts`](./filter_deprecation.ts): the legacy `#(filter)` request fields.
- A leaf (layer 12): `config.ts` reads it.

## Where to start reading

1. [`registry.ts`](./registry.ts)
2. [`deprecation_notes.ts`](./deprecation_notes.ts)
