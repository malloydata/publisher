---
"@malloy-publisher/server": patch
---

A stored answer the access checks cannot prove is answered live, never refused

A query a rollup, the served copy, or a persisted view or query answered was refused with 403 when the access checks could not prove the stored answer, even though the same query answered live. Adding a rollup could make a measure unqueryable: with a gated source whose base filters its rows with `where:`, every query reading the rollup through an `index.malloy` that did not import the base answered 403 `INHERITED_FILTER_UNVERIFIED`.

Now such a query is checked again as live, in full, and answered live. A caller live refuses still gets live's own refusal. The skip is never silent, because it is a Publisher bug: the path report names it with a new skip reason, `ACCESS_UNPROVEN`, and a `declineCode` of `rollup_access_unproven`, `served_copy_access_unproven`, `view_access_unproven` or `query_access_unproven`, the server logs an error naming the check that refused, the new counter `publisher_query_answer_unproven_total{leg}` counts it, and the package carries a `materialization-answer-unproven` warning, naming the source as the caller queried it, until it reloads. See [docs/materialization.md](docs/materialization.md#the-rules-a-stored-answer-is-held-to).
