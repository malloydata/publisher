# Pinning a run: readiness, the call budget, and what may move between arms

`eval.py run` freezes the run's pins in `run.json` through one writer
(`scripts/boxes/pin_rules.py`, `write_pins`); `eval-answer`'s
`reference/ledger-schema.md` lists them. This file says when a server is ready
to measure, how to choose the call budget, and what may change between two
arms you mean to compare.

## When the server is ready

Every runner asks one check, `pin_rules.ready`, before it measures:

- **A stale model is refused.** A package whose `loadErrors` entry says
  `stale: true` answers from an older compile. Fix the model, let it reload,
  and check `GET /api/v0/status` shows no stale entry. Only a latency replay
  may time a stale package, with `--allow-stale`.
- **Search must be settled.** The check sends cheap `get_context` probes and
  reads the `retrieval` field:
  - `semantic` on `CONFIRMATIONS` probes in a row: ready.
  - `indexing` (the index is building, and `get_context` returns no sources),
    or `lexical` with reason `vectors-rebuilding`: it waits as long as
    `retrieval_progress.embedded` rises, and gives up after two minutes with no
    progress (`STALL_WINDOW_S`). There is no fixed total wait.
  - `lexical` with no reason, from a server with no embedding provider: ready,
    and every call of the run is lexical. Semantic search needs
    `PUBLISHER_RETRIEVAL_EMBEDDING_API_KEY` in the server's environment (the
    Publisher does not read `OPENAI_API_KEY`).
  - `lexical` with a reason (`credential-withheld`, `vectors-rebuild-failed`),
    or `error` with a `retrieval_reason` (`no-credential`, `cooldown`,
    `provider-error`, `too-many-entities`, `unavailable`): not ready, at once.
    The message names the fix. Waiting does not change it. `cooldown` means a
    vector build with a new key failed; the server tries again at
    `lastError.retryAt`. A key the provider rejects on a first build shows as
    status `error`. The warm-up prints the `reason` and `lastError.message` in
    every case.
  - A refused sign-in: not ready. Sign in and run again.
- `eval.py serve model --warm-retrieval` runs the same check, and exits 3 when
  the index is not ready. Without the wait, the first answers' empty searches
  would be recorded as retrieval misses.

## The call budget

The call budget is `--max-turns`, written to `run.json` as `maxTurns`. Size it
from a pilot rather than taking the default: run the three cheapest cases
uncapped (`--max-turns 100`) and set the cap at twice their maximum. A set
whose questions join two or three sources does not fit a cap sized for
single-source lookups. `malloy-analysis` tells the answerer to persist, so a
tight cap fights that instruction.

## What may move between arms

Change the model or the measuring instrument in one step, never both.

- **Batching model edits is fine.** One edit per cluster is how
  `skill:eval-improve` works. Budget about five arms for a defensible claim (a
  baseline, two for the A/A, two after the edit), not one per edit.
  `running-a-run.md`, "Which run to reach for", says when a retrieval replay
  or a targeted run on a slice is enough.
- **The instrument holds still**: the golden, the judge and its prompt, the
  answerer model, its turn cap, effort and skills. Move one of those with the
  model and the result measures neither. When a golden is repaired during an
  improve run, that question is set aside and the rest are still compared
  (`keep-rule.md`, "What is counted"). Never quote a delta that counts it.
- **Name the answerer.** The same set can read very differently on two
  answerer models. No claim about "the agent" means anything until both arms
  name the same answerer.
