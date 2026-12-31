<!-- Repairing or holding a golden in a set kept only as files, with no R. Not a sixth step, and never improve. -->

# The golden side door

A wrong or doubted golden is settled here, outside the five steps and never by
improve: a checkpoint that mixes model edits with golden rewrites cannot be
rolled back.

- **In a set kept as stored rows** (an optimize workflow, any set with
  `[storage]`), a golden or question changes only through a command:
  `R repair` (`repair-agent.md`), `R review`, `verify_goldens.py --promote`.
  Never by hand.
- **In a set kept only as files, with no `R`,** a person edits `cases.jsonl`,
  only as this page says.

How to tell whether a golden is wrong is `auditing-a-golden.md`: read it
before repairing more than one golden, and before touching a set you did not
author. The statuses are in `set-states.md`.

## What comes through this door

- `invalid` and `ambiguous`: no re-derivation can settle them, and
  `--promote` refuses both.
- `suspect` and `verified_wrong` from the judge (`skill:eval-judge`,
  `reference/suspect-goldens.md`). The judge still scored against the golden
  as written, so its verdict stands until you look and agree. Settle these
  **before** improve runs: a doubted golden sends a modelling agent to fix a
  model that is already right.
- `BAD-GOLDEN` and `AMBIGUOUS-GOLDEN` from `skill:eval-diagnose`.

`provisional` does not come here: it is a golden nobody has checked yet, and
the fix is `verify_goldens.py --set <set> --promote`.

## Repair a bad golden (files only)

1. **Replay it yourself.** Run the stored `final_query` (or a query you can
   justify from the model) with `execute_query`, and write the rows to a golden
   artifact under `evals/<set>/`, never under the served package. If you
   cannot produce one trusted golden, hold it (below), or mark it `invalid` if
   the question itself is unusable. Never invent a number.
2. **Patch the case** in `cases.jsonl`: a new `golden` (kind, value or path,
   `canonicalQuery`, `status: provisional`) and `goldenRevision` incremented.
   Then `verify_goldens.py --set <set> --promote`, which marks it verified
   only when an agent that did not write it confirms it, or `--promote
   --attest`, which records who vouched. Do not edit any old `score` event.
3. **Bump `datasetVersion`** in `set.json`, and commit the ledger change so
   the repair is attributable.
4. **Close the issue as a repair**: `issue_status: fixed`, with a note that
   the golden changed, not the model.
5. **Open a new run** recording the new `datasetVersion`. A comparison with a
   run on the old version sets the repaired question aside (`keep-rule.md`,
   "What is counted").
6. **Re-score stored queries first**: `skill:eval-answer` with no new
   answerer (saved predictions, a fresh judge, new `golden_revision` stamps).
7. **Re-answer only if you still need a blind look.**

Never mix scores against the old and new golden in one aggregate.

## Hold an ambiguous golden (files only)

Use this when the golden cannot be scored and you cannot justify exactly one
replacement. With `R`, it is `R repair --qid <qid> --hold --reason "..."`.

1. **Do not invent a golden.** Leave the old one on the case for provenance.
2. **Patch the case**: `golden.status: ambiguous`, with a `reason` naming the
   defect and the competing replacements, and `goldenRevision` incremented.
   Never reword the question to settle it (`auditing-a-golden.md`, "Never
   change the question").
3. **Do not score it** until a later sample confirms a convention or a person
   picks a replacement. Its attempts get `verdict: null, reason:
   golden_ambiguous`.
4. **`issue_status: deferred`**, not `fixed`.
5. Old `score` events stay, with their `golden_revision`, and must not enter
   an aggregate that claims the model failed.

When later evidence makes one replacement plain, repair it as above.
