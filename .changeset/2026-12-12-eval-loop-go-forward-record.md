---
"@malloy-publisher/skills": patch
---

The eval skills use one rule per step, and a new record format

**A run recorded before this change has to be converted once.** The eval skills are still under development. Their stored rows, run folders and set stamps changed shape, and nothing reads the old shape any more. The same change renames the words a person reads.

**What to do.**

- Convert each record once: `python3 skills/eval-loop/scripts/convert_record.py <rows folder> --set <set folder> --runs <runs folder> --workdir <workdir>`. Add `--dry-run` first to see what it would change. It refuses a folder that is already converted, so running it twice is safe. Its docstring lists what an old row cannot say and how each is read.
- A decision is now `kept`, `dropped` or `undecided`, with a `reason`. The old words (`rejected`, `inconclusive`, `more_runs`, `confirmed`, `answers_changed`, `slower`) are gone from the rows, the output and the history app.
- The answer a question is scored against is a "golden" everywhere. Flags and files that said "key" say "golden": `--goldens-from`, `golden_audit.py`, the reasons `doubted_golden` and `golden_read`. The set files keep their `golden` field and the `dev` split value.
- Findings are written to `<run>/findings.jsonl`. A run's `events.jsonl` holds only what the measurement and the judge wrote. `review_transcripts.py --ledger FILE` is now `--findings RUN_DIR`.
- A golden names who has the authority over its answer, and the ways to reach it in the model (its routes) are stored beside the set in `routes.jsonl`, per model version. Convert a set once: `python3 skills/eval-import/scripts/convert_set.py --set <set folder> --write`.
- A quality candidate states the kind of edit: `R candidate --edit-kind <describe|structure|define|curate|index>`. An edit that defines a business term names who says so with `--attested-by` (once for each source), or is flagged and asks for a reason.
- An edit that adds a field to the model is sent the searches earlier answerers sent, free, before its answer check is paid for. `R measure` stops when a new field is neither returned nor named in a description that comes back; `--why` goes past it. `--skip-search` is no longer part of the usual command: it is only for an edit that changes a guide or a convention while search findings are open.
- A question the model has no definition for has no route. In `routes.jsonl` the query that gives its golden's value is kept as `derivation`; `convert_set.py --write` moves an old line.
- `score_targets.py`, `box.py score --credits` and `history_model.py --materialize` are removed.
- A latency replay times each query 3 times by default (was 5 when the replay was run directly), and its typical time is weighted by how often each query runs.

**What decides differently.** Each try of a question has an outcome: right, right by another route, followed the set's policy for an unclear question, or wrong with a tag for how. "Near match" is gone; the converter reads an old one as wrong. The pass rate is right answers over right plus wrong: an answer the judges were not sure of is neither, and is shown as its own count. Search counts as found only when it returned every field of one of the golden's routes, on that route's source. An answer that failed on the environment is void, so its run reads incomplete. A stale model is refused by every runner. A golden with no status is provisional and is not scored. A number matches a golden to one part in a million, plus half its last stated decimal place. An unattended run goes through the same decide step as an attended one. `reference/boxes.md` in the eval-loop skill describes the steps and where each rule lives.
