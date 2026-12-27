# Sample logs

Read `concepts.md` first. This file is the home of Collect's rules: which
logged texts count as questions, near-duplicates, the window and the sample
size. The rules are code in `scripts/boxes/collect_rules.py`.

**Goal:** add to the set the questions people asked of the target since the
last sample, each with a golden a separate agent derives.

1. `R begin --task sample-logs --target <target>`. The set audit runs first
   (`../reference/sizing-a-set.md`). This run grows the set, so it goes ahead
   on the gaps more questions close (groups, coverage, pairs, traffic) and is
   refused only for the others.
2. **Choose the window.** The dates the instruction names; else from the end
   of the last sample (the newest `log_sample` row for this target) to now;
   else leave out `--since` and `R` reads the last 7 days (`WINDOW_DAYS`).
   Never older than the logs keep.
3. **Read the logged questions** for the target over the window, grouped by
   text: the text, asks, users, `own_asks` (asks by the identity this run
   acts as since this workflow run started, which `R begin` printed),
   `identity_asks` (that identity's asks in all), first and last seen. Your
   host's setup has the query. Save the result as returned to
   `<logs>/questions.json`, including the row of asks with no question text.
4. `R sample-logs pick --rows <logs>/questions.json --since <d> --until <d>`.
   By script, in this order:
   - drops this run's own asks (a question only it asked is set aside as
     `own`). The person the run acts for may ask real questions under the
     same login; those are kept unless the instruction says to leave out all
     of that person's asks (`--exclude-identity`);
   - sets aside a text that is not a question about the data, by regular
     expressions (`kind_of`): no text, a test label, an instruction,
     discovery ("what tables are there"), a follow-up, or fewer than 2 words
     that say what it asks;
   - merges near-duplicates: word overlap of 0.8 or more after stop words,
     with the same numbers (`NEAR_DUPLICATE`, chosen by judgement, not
     measured);
   - drops a question the set already covers, by the same overlap;
   - picks up to `--n` (20 by default, `SAMPLE_SIZE`): the questions asked by
     the most users first, then a seeded random draw from the rest.
5. **Review the pick** (your judgement; the rules above misfile some texts).
   Read `<logs>/candidates.jsonl`, `set_aside.jsonl` (each text left out, and
   why: its kind, `own`, or `not_sampled`) and `summary.json` (questions
   only, no goldens). `covered.jsonl` holds only the qid each covered group
   matched; its texts are in `<logs>/questions.json`. Then:
   - delete the line of a candidate that is plainly not a question about the
     data;
   - add back a real question the rules set aside: `python3
     <eval-loop>/scripts/sample_logs.py add-back --set <set> --question
     "<the text as set_aside.jsonl holds it>"`;
   - add back a covered match that is not the stored question by hand, as a
     line of its own: `{"question": "<the text as asked>", "asks": <n>,
     "users": <n>}`.
   Note each change and why.
6. `R sample-logs keys`. A separate agent derives each golden on the truth
   model (eval.toml `[truth]` names where it is served), never on the
   target (with no truth model, on the model server), or says it has no answer
   (eval-import `reference/deriving-a-golden.md`). A question the data cannot
   answer, confirmed by two queries, gets a refusal as its golden and is
   scored. A question whose term nobody defines gets every reading as its
   golden, and the set's policy for an unclear question scores it. Each new case gets its group by `collect_rules.split_for`
   (`../reference/sizing-a-set.md`), the tag `from_logs`, and its id as its
   family. It appends the cases to `<set>` and seals them. For the goldens
   that rest on the model's definition, and for those with a term nobody
   defines, it then asks the golden agent, in one more paid call for all of
   them, for a query over the served model that answers each question (a
   route), and runs each on the model server. Only that call sees the served
   model, so a term it defines moves its golden to that field. A step whose
   only such goldens have an undefined term pays for the call for them. On a
   model that is not merged (your own uncommitted edits, say), nobody is
   asked about those, nor about a golden that rests on the model with no
   truth server to check it: it says why, and prints the commands to run
   once the edits are merged. The goldens are kept as derived. Then an agent
   that did not write a golden checks its value, one paid call for each, and
   each golden is stored `verified` or `needs_review`, or stays `provisional`
   when the check had no usable answer
   (`../reference/set-states.md`; the steps are in eval-import
   `reference/deriving-a-golden.md`). With no raw data that is enough, and
   `verifiedBy` says the model gave the value. Where raw data and the model
   differ, the golden goes to a person with both values. It prints how many
   were verified and on what, how many went to review and why, and the command
   that checks the rest later.
   It writes the new `case`, `golden` and `case_ask` rows, and `spend` rows
   for the routes and the checks: load them like every other CSV. It exits 3 when the turn
   runs out: run it again next turn, and nothing is paid for twice. Never
   open `new_cases.jsonl`.
7. **Enough?** Fewer than 5 new questions, or a window the logs could not be
   read for: say so; the measurement goes on with the set as it is.
8. `R end`. Logs unreadable: `R end --status stopped --reason
   logs_unreadable`. No new question: `R end --status skipped --reason
   no_questions`. Then go on to `measure-quality` in this workflow run.

The new cases reach storage as rows. With an approved set in a repository
(`pull_set.py --base`) they wait there, not scored, until a person takes them in
by a pull request (`../reference/set-states.md`): say how many wait. With none, the
next `pull_set.py` brings them into every later run's set. A golden that needs review shows in the history
app under "Right answer needs review", without its value; a person decides
with `review-set.md`.

**Reply:** the window, asks read, the share with no question text, what was
set aside and why, the share the set already covered, your changes to the
pick, and how many goldens were derived, were refusals, had two readings or
had no answer.
