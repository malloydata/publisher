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
- A latency replay times each query 3 times by default (was 5 when the replay was run directly), and its typical time is weighted by how often each query runs.

**What decides differently.** The pass rate is passes over passes plus fails: a near match and an answer the judges were not sure of are neither, and are shown as their own counts. An answer that failed on the environment is void, so its run reads incomplete. A stale model is refused by every runner. A golden with no status is provisional and is not scored. A number matches a golden to one part in a million, plus half its last stated decimal place. An unattended run goes through the same decide step as an attended one. `reference/boxes.md` in the eval-loop skill describes the steps and where each rule lives.
