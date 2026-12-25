# annotations

## Purpose

How Publisher reads the annotation routes it owns (`#(doc)`, `#(index)`,
`#(materialize)`, `#(rollup)`, `#(column)`, `#(dbmeta)`, the governance
routes and the rest) and MOTLY tags. It holds the route registry
(`PUBLISHER_ROUTES`), route detection, payload and tag parsing, the per-route
checks that fail a load on a malformed note, and the annotation facts a
compiled model carries.

The rules are written up in
[`docs/annotation-rules.md`](../../../../../../docs/annotation-rules.md). The
reference in
[`docs/annotation-reference.md`](../../../../../../docs/annotation-reference.md)
is generated from the registry here.

It does not walk a model to find the notes or collect the findings: that is
`service/model/annotation_near_miss.ts`, run per model by
`service/model/model_annotation_findings.ts`. It does not act on what a route
means: gates are `service/governance/`, materialization is
`service/materialization/`, reports are `service/reports/`.

## Interface

**Public files:** every file (an open library).

- [`annotation_reader.ts`](./annotation_reader.ts): the registry and the
  route readers. `PUBLISHER_ROUTES`, `RouteSpec`, `Placement`, `routeOfNote`,
  `payloadOfNote`, `payloadsOnRoute`, `isOnRoute`, `readRouteTag`,
  `governanceRouteOf`, `isGovernanceRoute`, `accessWordAdvice`, `marksSecure`,
  `marksAgentHidden`, the closed key sets
  (`MATERIALIZE_KEYS`, `ROLLUP_ROUTE_KEYS`, `EXTRACT_KEYS`, `INDEX_KEY_PATHS`
  and others), `AnnotationFinding`, and the finding codes. The most imported
  file here: `service/materialization/`, `governance/`, `model/`, `reports/`,
  `package/`, `extracts/`, `entities/`, `compile/` and `retrieval/model/`.
- [`annotations.ts`](./annotations.ts): helpers over Malloy's raw annotation
  bundle (`AnnotationsDef`, `AnnotationNote`): `ownModelNotes`,
  `modelNoteTexts`, `annotationTexts`, `ownLevelNotes`, `NotePosition`.
  Used by `materialization/`, `governance/`, `reports/`, `model/`.
- [`tag_copies.ts`](./tag_copies.ts): the bound on what a tag's `:=` copies
  add up to. A file that parses a tag or makes a Malloy `Runtime` imports it
  for its effect.
- [`motly.ts`](./motly.ts): MOTLY parsing, `parseMotly`, `motlyTag`,
  `parseRouteTag`, `parseBounded`, `hasEnvReference`, `docCommentText`,
  `readStartingGivens`, `MAX_ANNOTATION_CHARS`. Used by `reports/`,
  `materialization/`, `governance/`, `compile/` and others.
- [`annotation_facts.ts`](./annotation_facts.ts): `modelAnnotationFactsOf`,
  `ModelAnnotationFacts`, `indexedFieldsOf`, `withAnnotationFacts`. Used by
  `service/package/`, `materialization/` and a controller.
- Per-route checks, called from `service/model/annotation_near_miss.ts`:
  [`annotation_placement.ts`](./annotation_placement.ts) (placement, parse
  and statement checks for every route),
  [`index_note.ts`](./index_note.ts), [`column_note.ts`](./column_note.ts),
  [`dbmeta_note.ts`](./dbmeta_note.ts), [`rollup_note.ts`](./rollup_note.ts),
  [`old_key_forms.ts`](./old_key_forms.ts) and
  [`retired_preaggregate.ts`](./retired_preaggregate.ts).
  `index_note.ts` also gives `indexPolicyOf` to `service/entities/` and
  `retrieval/model/`;
  `column_note.ts` and `old_key_forms.ts` are also read by
  `service/extracts/`.
- [`annotation_reference.ts`](./annotation_reference.ts):
  `annotationReference`, used by `scripts/generate-annotation-reference.ts`
  (`bun run generate-annotation-reference`).

It is part of `service/core/`, an open library (every file public).

## Domain model

- **Route** (`RouteSpec` in `PUBLISHER_ROUTES`): where it attaches
  (`attachesTo`, a list of `Placement`s), its closed key set, whether it is
  reserved, deprecated (`replacedBy`), or set to `enforcement: "warn"`.
- **Note**: one annotation text on a placement (`AnnotationNote`, or
  `PlacedNote` in the placement check). Its route is decided by Malloy's own
  `routeOf`, never a regex.
- **Finding** (`AnnotationFinding`): a route, an outcome (`malformed`,
  `unservable` or `deprecated`), a code, a message, and optionally a rewrite
  and a location. Codes follow `<route>-<problem>`: `<route>-invalid`,
  `<route>-unparseable`, `<route>-unknown-key`, `<route>-retired-key`,
  `annotation-old-key-form`, `preaggregate-retired`. A malformed finding
  fails the load unless the route is set to warn.
- **Facts** (`ModelAnnotationFacts`): each source's `#(index)` dimensions and
  how the package's build plan stores each source and measure, read from the
  plan, not the annotation text.

## Architecture

- `annotation_reader.ts` is the base. `motly.ts` parses tags.
  `annotation_placement.ts` applies the registry's generic checks, and skips
  what a route's own check (the `*_note.ts` files) already reports, so each
  note gets one finding.
- Pure, apart from `motly.ts` logging a dropped `@env.` reference through the
  logger. No locks, no I/O, no persistence.
- Imports Malloy (`@malloydata/malloy`, `malloy-tag`, the MOTLY parser), the
  API types, a few `service/materialization/domain/` modules (freshness,
  table names, query metadata), `../source_identity` and
  `deprecations/deprecation_notes`. Lint rule R15 holds it, with the rest of
  `service/core/`, to those layers.
- Ratchet specs: `annotation_route_ratchet.spec.ts`,
  `route_class_differential.spec.ts`, `motly_sdk_parity.spec.ts`;
  `annotation_reference.spec.ts` fails while the generated reference is
  stale.

## Where to start reading

1. [`annotation_reader.ts`](./annotation_reader.ts): `PUBLISHER_ROUTES` and
   `RouteSpec`
2. [`annotation_placement.ts`](./annotation_placement.ts)
3. [`motly.ts`](./motly.ts)
4. [`index_note.ts`](./index_note.ts), as an example of one route's check
