# Sample logs

Read `concepts.md` first.

**Goal:** add to the set the questions people actually asked of the target
since the last sample, each with a golden a separate agent derives, so the
set measures what people ask and not only what someone wrote down.

1. `R begin --task sample-logs --target <target>`. The set audit runs first.
   This run grows the set, so it goes ahead on the gaps more questions close
   (groups, coverage, pairs, traffic) and is refused only for the others.
2. **Choose the window.** The dates the instruction names; else from the end
   of the last sample (the newest `log_sample` row for this target) to now;
   else leave out `--since` and `R` reads the last week
   (`scripts/boxes/collect_rules.py`, `WINDOW_DAYS`). Never older than the
   logs keep (your host says how long).
3. **Read the logged questions** for the target over the window, grouped by
   text, with for each: the text, how many times it was asked, by how many
   users, how many of those asks the run made itself (`own_asks`: asks by
   the identity this run acts as, since this workflow run started, which
   `R begin` printed), how many that identity made in all
   (`identity_asks`), first and last seen. Your host's setup has the query. Save
   the result as returned to `<logs>/questions.json`. Asks whose client sent
   no question text come back as one row with an empty text; keep it.
4. `R sample-logs pick --rows <logs>/questions.json --since <d> --until <d>`.
   It drops this run's own asks (a question only it asked is set aside as
   `own`). The person the run acts for may also ask real questions under the
   same login: those are kept, unless the instruction says to leave out all
   of that person's asks (`--exclude-identity`). It sets aside what is not a question about the data (no text, a test
   label, an instruction, discovery like "what tables are there", a
   follow-up), merges near-duplicates, drops what the set already covers, and
   picks up to `--n` (`collect_rules.SAMPLE_SIZE` by default): the questions
   asked by the most users first, then a seeded random draw from the rest.
   `scripts/boxes/collect_rules.py` holds each of these rules.
5. **Review the pick.** Read `<logs>/candidates.jsonl` and `summary.json`
   (questions only; no goldens). No command does this step: edit the pick
   itself. Delete the line of a candidate that is plainly not a question
   about the data. Add back a real question the rules set aside as a line of
   its own, `{"question": "<the text as asked>", "asks": <n>, "users": <n>}`,
   from `questions.json`. Note each change and why.
6. `R sample-logs keys`. A separate agent derives each golden on the truth
   model in the history package (the set's eval.toml `[truth]` names where it is
   served), never on the target, or marks the question as having two
   readings or no answer. A question the data cannot answer (a season it
   does not hold), confirmed by two different queries, gets a refusal as its
   golden and is scored: naming the gap passes, a figure fails. Each new case
   gets its group by `collect_rules.split_for` (a set under 100 questions in
   one group stays one group), is tagged `from_logs`, and has its id as its
   family, so a grown set passes its own audit. It appends
   the new cases to `<set>`, seals them, and re-runs both derivations on the
   truth model (`verify_goldens.py --promote`). A golden whose two derivations
   agree is stored `verified`; any other is stored `needs_review` and is not
   scored until a person accepts it. It writes the new `case`, `golden` and
   `case_ask` rows: load them like every other CSV. It exits 3 when the turn
   runs out: run it again next turn. Never open `new_cases.jsonl`.
7. **Enough?** Fewer than 5 new questions, or a window the logs could not be
   read for: say so; the measurement goes on with the set as it is.
8. `R end`. When the logs could not be read, `R end --status stopped
   --reason logs_unreadable`; when they held no new question, `R end
   --status skipped --reason no_questions` (`concepts.md`, "Ending a step
   early"). Then go on to `measure-quality` in this workflow run.

The new cases reach storage as rows, and the next `pull_set.py` brings them
into every later run's set. No file in any package changes. A golden that needs
review shows in the history package's app, under "Right answer needs review", without its
value. A person's decision on it is stored with `review-set.md`.

**Reply:** the window, asks read, the share with no question text, what was
set aside and why, the share the set already covered, your changes to the
pick, and how many goldens were derived, were refusals, had two readings or had
no answer.
