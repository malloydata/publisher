# malloy_behaviour

## Purpose

Specs that pin Malloy's own behaviour where Publisher depends on it or works
around it. Each file is one finding, named by its id (`a14_…`, `g_p2_…`,
`q5_…`). Its header says what Malloy does today, the upstream issue if one
is filed, and which Publisher code to delete when Malloy changes. When a
spec here starts failing, Malloy has changed: read the header, delete the
workaround it names, and delete or update the spec.

The findings cover:

- MOTLY annotation parsing: routes, deleted keys, value faults, merge
  locations, filter literals (`a6`, `a7`, `a8`, `a11`, `a14`, `a15`).
- Givens: value binding, names under an import rename, gates in the
  importer's scope, filter givens (`g_p1` to `g_p4`).
- Source identity and the IR: URL spellings, `extends` edges, the source
  registry, sourceID shape, parse symbols, queries listed as sources (`n1`,
  `n2`, `n3`, `n5`, `n8`, `n10`).
- Queries and results: `PreparedQuery.givens`, drill metadata, result
  wrapping, `malloyToQuery`, `isIntrinsic` (`q4`, `q5`, `q6`, `q16`, `q18`).
- Persistence: `#@ persist` ignored on a table-shaped source (`f3`).

[`pending_advisories.spec.ts`](pending_advisories.spec.ts) holds `it.todo`
placeholders for findings whose reproductions are not public yet.

It does not hold the workarounds themselves; each header names where its
workaround lives (for example `service/core/` annotation readers,
`service/model/ir/`, `service/entities/`).

## Interface

None: tests only. They run with the server's unit tests
(`bun run test:unit` in `packages/server`, which runs `bun test ./src`), or
one at a time with `bun test src/malloy_behaviour/<file>`. Most compile small
Malloy models against an in-memory DuckDB through the public
`@malloydata/malloy` API.

## Domain model

None. The specs work on Malloy's public API and IR (`Model`,
`PreparedQuery`, `modelDef`, MOTLY tags).

## Architecture

Each spec stands alone and imports Malloy packages directly, plus the odd
helper from `test_helpers/`. ESLint counts the directory as an adapter
(rule R16 in `eslint.config.mjs`), so it may not import
`service/environment/`. Its place in the directory layout is in
[server-structure.md](../../../../docs/design/server-structure.md).

## Where to start reading

1. [`a14_motly_value_faults.spec.ts`](a14_motly_value_faults.spec.ts): a typical finding with an upstream issue.
2. [`q4_prepared_query_givens.spec.ts`](q4_prepared_query_givens.spec.ts): a finding that names Publisher code to delete.
3. [`pending_advisories.spec.ts`](pending_advisories.spec.ts): what is not public yet.
