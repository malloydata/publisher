<!-- Measuring get_context retrieval on its own, with no answerer and no judge. Read it before changing a retrieval setting, a model's docs for findability, or the server. -->

# Replaying retrieval requests

`scripts/retrieval_replay.py` sends each case's search targets to `get_context`
as one call and scores the field ids that come back against the case's labels.
No answerer and no judge: 50 cases take a few minutes. It answers "did this
change make the right fields come back?", never "does the agent now answer
correctly?" (a full run, `running-a-run.md`).

## The case format

A case is replayed when it carries `searchTargets`; others are skipped and
counted.

```json
{"qid": "storefront-retrieval-top-category-phrases",
 "question": "Which product category brings in the most revenue, and how much?",
 "tags": ["nearTwin"],
 "searchTargets": [
   {"target_type": "measure", "search_text": "total revenue",
    "expectedEntities": {"required": ["measure:order_items:total_sales"]}},
   {"target_type": "dimension", "search_text": "product category of the item sold",
    "expectedEntities": {"requiredAnyOf": [["dimension:order_items:category",
                                            "dimension:products:category"]]}}]}
```

- The targets are the case's `searchTargets` (`skill:eval-answer`'s
  `reference/ledger-schema.md`), validated by `import_cases.py`. Only this
  replay scores against them; an answer run's search is scored on the golden's
  routes. `target_type` and `search_text` are sent as written; a target with
  no `search_text` lists every entity of its type. `example_values` is sent on
  a `dimension` target, the only type that takes it.
- A target's `expectedEntities` is that one search's label: what it should
  return. `required`, `requiredAnyOf` and `acceptable` mean what
  `reference/ledger-schema.md` says. The case's labels are every target's,
  merged, plus what the question's answer needs: the needs of its closest
  route on the served model version, when the set holds routes for it
  (`golden_routes.py`, `reference/framework.md`). The row's `route_search`
  says what this one search did for them (`first_search`, `never`, `no_route`,
  `undecided`), and the summary counts each. A case's own `expectedEntities`
  is not read. For a verdict on a question's search, use the search check
  (`R measure --search`), which scores the routes alone.
- `"absent": true` on a target labels it as not in the model; `closest` lists
  the near misses a response may offer instead. An absent target names no
  required id (`import_cases.py` refuses one that does).
- A target's own `tags` (`not-found`, `several-readings`) add to the per-tag
  breakdown; `--tag` and `slices.json` read case tags only.
- A case's `scope` (`{"environment", "package", "model_path", "source"}`)
  replaces the set's scope. `--case-scopes` says every case has one, and then
  no `--environment` or `--package` is needed. `scopes`, a list, searches
  several packages; `"scopes": []` sends no scope.
- `givens` and `filter_params` are sent as written. A model that scopes rows
  by a given returns no stored values without it.
- A case with no required field has no recall; it is reported as unlabelled
  with the number of entities returned.
- `question` goes along as `user_prompt`, which the server records and does
  not match on.

The scope is `[model]` environment and package from `eval.toml` and
`targetModelPath` from `set.json`. Flags override each.

## Running it

```bash
python3 skills/eval-loop/scripts/eval.py serve model --set examples/storefront-evals/storefront-retrieval --warm-retrieval
python3 skills/eval-loop/scripts/eval.py replay --set examples/storefront-evals/storefront-retrieval --label baseline-01
```

Start the server with `PUBLISHER_RETRIEVAL_EMBEDDING_API_KEY` set, or every
ranking is lexical (the run records `retrievalMode`). The replay waits for
retrieval to be ready (`reference/pinning-a-run.md`); a call answered
`indexing` or `error` mid-run counts as an error, not a miss. A replay with too
many errored requests is marked `incomplete` and exits 1
(`scripts/boxes/measure_rules.py`). It refuses a package the server says is
stale.

Another MCP server: pass `--mcp-url`, and `--target platform` with
`--environment` and `--package` when its names differ from `eval.toml`.
`--mcp-header 'Name: value'` (repeatable) adds a header to every request; only
header names are written to the run. `--get-context-url <url>` posts each
request straight to a retrieval service over HTTP, with the `--mcp-header`
values as headers and no readiness probe. A host does not say which model
version it serves, so a platform replay reads no routes unless
`--routes-model <contentHash>` names one; without it, a set that holds routes
prints and records `route scoring skipped: no served content hash`, and each
case is scored by its targets' own labels alone. A `--routes-model` the set
holds no routes for is refused, and so is one that differs from the hash a
local server says it serves.

For a set from a versioned bundle, `--set-version` and `--set-manifest` record
the version and its manifest's sha256 in `run.json`.

## What it reports

Per case in `results.jsonl`, and pooled over scored cases (each case weighs the
same) in `summary.json` and on the console:

| field | meaning |
|---|---|
| `recall_exact` | the share of needs with an id that came back exactly. The headline |
| `recall` | the share of needs that came back on their own source, by Score's one rule (`score_rules.delivered`). The same name on another source, or a name only in returned docs, does not count |
| `precision` | returned ids that are required, in an any-of group, or acceptable, over every returned id, source cards included. None when nothing came back (`empty_responses` counts it) |
| `missing`, `noise` | needs that did not come back, and returned ids that are not labelled |
| `targets` | per target: recall and precision of what that search returned against its own `expectedEntities` (`target_outcomes.py`, `skill:eval-answer`). Pooled as `target_recall` |

`summary.json` also holds `per_target`, pooled over search targets instead of
cases; tune a retrieval engine on these:

| field | meaning |
|---|---|
| `recall` | required answers that came back for their own target, over required answers; exact ids only |
| `recall_anywhere` | the same, counting an answer that came back under any target of the call |
| `precision` | of the entities the labelled targets returned, the share that are required, acceptable or a labelled closest field. Source cards count only for a `source` target |
| `best_pick` | targets whose first hit (the engine's ranking) is a required answer |
| `not_found` | `absent` targets that returned nothing, or only `closest` or `acceptable` fields |

`latency_p50_s`, `latency_p90_s` and `latency_p95_s` are request times, one
request at a time.

`checks` counts four promises every response should keep, with examples:

| check | holds when |
|---|---|
| `not_found_says_so` | every target that returned nothing is named in the response's `warnings`. Only on a host that returns `warnings` |
| `pinned_source_only` | with a scope that pins one source, every returned entity is on that source's card |
| `one_card_per_source` | no source of one package comes back on two cards |
| `cut_says_so` | a response that returns fewer sources than were available (`returned` under `total_available`) carries a warning. Only on a host that reports both |

`by_tag` repeats the pooled numbers per tag. `events.jsonl` holds one
`tool_call` event per case; `ledger.py validate` checks it like any run.

Compare two replays with `flip_table.py --a <run> --b <run>` (add `--set <set>
--slice <name>` or `--tag` for part of the set): required answers gained and
lost per target, changed best picks and not-found targets, precision and
latency side by side. A target whose search or label changed is set aside.

Two runs compare only when they replayed the same cases (`datasetSha`, or
`setVersion` and `setManifestSha256`) against the same retriever
(`retrievalMode`). Run the same configuration twice first: their gap is the
noise a change must beat.
