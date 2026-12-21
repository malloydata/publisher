<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# retrieval

## Purpose

Discovery: indexing each package's sources, fields and values, and ranking what `get_context` and
`search_database_schema` return. Its settings are the `retrieval` block
([`docs/configuration.md`](../../../../docs/configuration.md)).

## Interface

**Public files:** `registry.ts` and `service.ts`.

- [`service.ts`](./service.ts): `RetrievalService`, built once by the composition root over the
  environment store and the catalog database: search, schema ranking, package embedding sync and
  purge.
- [`registry.ts`](./registry.ts): `RetrievalRegistry`, the one owner of everything retrieval
  remembers between calls (index build states, caches, held result pages, the embedding queue, the
  chat model).

## Domain model

A package's **entities** (sources, dimensions, measures, views, joins, values) are indexed per
package; a **search target** (`{target_type, search_text}`) is ranked against them by keyword and,
when configured, embeddings and an LLM judge. Caches keyed by a `Package` are `WeakMap`s, so a
reload drops them.

## Architecture

| Directory | Holds |
| --- | --- |
| [`index/`](./index) | Building and refreshing the keyword, value and embedding indexes |
| [`search/`](./search) | Ranking, grouping, held result pages, the authorize filter on what is shown |
| [`model/`](./model) | The package's entities as retrieval reads them |
| [`llm/`](./llm) | Chat and embedding providers, credentials, caches and metrics |

- Above the domain: R1 keeps it from importing an adapter; R4 keeps the domain from importing it.
- No module reads a registry it was not handed, so a spec builds a fresh one.

## Where to start reading

1. [`service.ts`](./service.ts)
2. [`registry.ts`](./registry.ts)
3. [`search/`](./search), starting with `engine.ts`
