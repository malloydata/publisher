# retrieval/search

## Purpose

Answers one ranked `get_context` call (a call with search text) against a package's built index. The answer is a list of source cards, best first, each holding the fields that answer the call's targets. It also holds the response serialization a listing shares, and the query-time value lookup that reads stored values through the normal query path.

The six steps and their rules, as an operator sees them, are in [docs/configuration.md, "How get_context searches"](../../../../../docs/configuration.md#how-get_context-searches) and ["The judge"](../../../../../docs/configuration.md#the-judge). [docs/retrieval-replay.md](../../../../../docs/retrieval-replay.md) describes the snapshot test that pins the answers.

It does not build the index ([`../index/`](../index/README.md)) or read the model ([`../model/`](../model/README.md)). It does not parse the MCP request or wrap the result: `mcp/tools/get_context_tool.ts` and `get_context_request.ts` do, and a listing is answered there. It does not enforce gates itself: value lookups run through `usecases/query`, where `service/governance` applies them.

## Interface

- [`engine.ts`](engine.ts): `runFcjQuery(args)`, the whole ranked call, called by [`../service.ts`](../service.ts) (`search`). `TraceMode` is imported by `mcp/tools/get_context_tool.ts`.
- [`response.ts`](response.ts): `toSourceResults`, `projectEntity`, `entityId`, `makeWarningsFor`, `skillsFor`, `listingPageWarning`, `unsupportedTargetWarnings`. Used by `mcp/tools/get_context_tool.ts` for listings as well as by `format.ts`.
- [`declared_inputs.ts`](declared_inputs.ts): `checkDeclaredInputs` and `undeclaredGivensRefusal`, used by `authorize.ts` and by `mcp/tools/get_context_tool.ts`.
- [`values.ts`](values.ts): `queryDistinctValues`, `valueFetcherFor`, and the `QueryModelResolver` and `ValueQueryDeps` types the [`../registry.ts`](../registry.ts) implements. Also read by `../index/values_index.ts`.
- [`value_match.ts`](value_match.ts): `matchValues`, `scoreValue`, `normalizeText`; pure value-spelling scores, also used by `../index/`.
- [`held_results.ts`](held_results.ts): `HeldResults`, held by [`../registry.ts`](../registry.ts).

## Domain model

- **`Target`** and **`Query`** ([`find.ts`](find.ts)): one search target (type, text, example values) and its embedded form.
- **`Hit`** / **`Hits`** ([`find.ts`](find.ts)): a catalog node ranked for one target, at most `HITS_PER_TARGET` per target.
- **`SourceGroup`** and **`Offer`** ([`group.ts`](group.ts)): a kept source and the fields it offers each target, its own or through its joins.
- **`Field`** ([`fields.ts`](fields.ts)): an offered field; a field reached through a join has a `joinedKey` naming the joining source and path.
- **`RankedSource`** ([`rerank.ts`](rerank.ts)): a kept source in its final order, with its picks, and `unchecked` when its judge call failed.
- **`JudgeOption`**, **`JudgePick`**, **`JudgeVerdict`** ([`judge.ts`](judge.ts)): what a pick call is shown and what it answers.
- **`SourceCard`** ([`response.ts`](response.ts)): one card of the response, snake_case, matching the hosted retrieval API's shape.
- **`HeldResult`** ([`held_results.ts`](held_results.ts)): a complete result held for its later pages, for `FCJ_RESULT_TTL_MS` (10 minutes).

## Architecture

[`engine.ts`](engine.ts) runs six boxes in order. Each reads one value, returns one, and talks to at most one outside system:

1. **authorize** ([`authorize.ts`](authorize.ts), with [`declared_inputs.ts`](declared_inputs.ts)): the scope, minus deny-all and locked sources; the stored-value filter from the caller's givens; or a refusal.
2. **build queries** ([`queries.ts`](queries.ts)): one embedding call for every target's text.
3. **search** ([`find.ts`](find.ts)): for each target, up to four ranked lists, fused by reciprocal rank: embedding closeness, BM25 keywords, and stored-value matches by spelling and by meaning ([`value_match.ts`](value_match.ts)).
4. **group by source** ([`group.ts`](group.ts), [`fields.ts`](fields.ts)): keep at most `KEPT_SOURCES` sources, each offering its own hits and those it reaches by joins (via `../model/reach.ts`). Pure.
5. **rerank** ([`rerank.ts`](rerank.ts), prompts in [`judge.ts`](judge.ts)): one pick call per kept source and one ordering call, run together under the request's call limit and concurrency pool. A failed call degrades to unjudged top hits with a warning; it never drops its source.
6. **format** ([`format.ts`](format.ts), [`response.ts`](response.ts)): the cards, `clusters`, `coverage` and warnings, then paged by [`pages.ts`](pages.ts).

A request with no `ready` index answers `retrieval: "indexing"` and kicks the build (`../index/engine_state.ts`); it never waits. The whole call has a 90-second deadline and is aborted when the client cancels. A timed-out call answers every target as unresolved; it never falls back to a cheaper search.

Paging: the complete result is held in memory ([`held_results.ts`](held_results.ts)), keyed by a hash of the normalized request (scope, givens and filter values included) and tied to the index it was computed on. A later `offset` reads the same result rather than re-running the judge. The holder is bounded by count and characters.

Value lookups ([`values.ts`](values.ts)) run through `QueryUseCase` under the process's query cap (`QuerySlots`), so `#(authorize)` and `#(access_filter)` apply. Each lookup carries the caller's identity for the access record.

Telemetry: each box is timed into `publisher_get_context_box_duration_ms` ([`get_context_metrics.ts`](get_context_metrics.ts)) and, on request, a per-box trace (`TraceMode`: `none`, `summary`, `full`).

Dependencies in: [`../index/`](../index/README.md), [`../model/`](../model/README.md), [`../llm/`](../llm/README.md), [`../registry.ts`](../registry.ts), `usecases/query`, `service/governance/access_record`, `service/query`, `service/skills`, `service/package`, `settings`. Dependencies out: [`../service.ts`](../service.ts), [`../index/`](../index/README.md) (values), [`../model/catalog.ts`](../model/catalog.ts) (`entityId`) and `mcp/tools/get_context_tool.ts`.

## Where to start reading

1. [`engine.ts`](engine.ts): the six boxes, the deadline and the trace.
2. [`find.ts`](find.ts): how a target's hits are ranked.
3. [`group.ts`](group.ts): which sources are kept and what they offer.
4. [`rerank.ts`](rerank.ts): the judge calls and how they degrade.
