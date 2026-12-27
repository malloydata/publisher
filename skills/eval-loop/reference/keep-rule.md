# The keep rule (quality)

This is the one home of the quality keep rule. The owner's words:

> Look at gains and losses, and typically pick the best net result, but if
> there is a ton of movement, or bad failures or losses on easy or critical
> questions, then use judgement.

`R decide` runs `eval.py accept`: the script checks the numbers, and you judge
where it asks you to. The latency keep rule is in `latency-concepts.md`, "The
keep rule".

## What is counted

Every run of the base is one side, every run of the candidate the other.
`eval.py accept --run <a> --run <b>` compares against `--baseline record` (the
newest stored full run of the parent model) by default. Each try of a question
is a pass, a fail or neither (`../workflows/concepts.md`, "What counts as
scored"). Neither is in no rate and is never a regression. A try with no
verdict is not a try. The **score** covers every working question both sides
passed or failed at least once, targets included. Per question, after the
rule's reruns (`boxes/compare_rules.py`, `counted`):

- **lost:** it passed every try of the base the record holds, and fails 2 or
  more tries with the candidate. One fail is not yet a loss;
- **gained:** it never passed at the base and passes a larger share with the
  candidate, or it passed only some base tries and passes every candidate try;
- **unstable before the edit:** it passed only some base tries and not every
  candidate try. It is set aside: neither gained nor lost, and out of the
  pooled rate. The decision names it and its finding: it is still a failure
  to aim an edit at;
- **net:** gained minus lost.

Every lost question is listed, in the result, the decision row and the history
app. A **stable pass** passed every one of 3 or more base tries. It
**regresses** when it fails 2 or more candidate tries. One that fails once is
rerun to 6 tries, and one failure in 6 is not a regression (`boxes/compare_rules.py`).

A question whose wording or golden changed since the baseline is set aside and
listed, never counted as fixed or lost. So is a question with a try, on either
side, whose fields the model server served unpicked though it is set to have
its model pick them (`boxes/compare_rules.py`, `UNPICKED_TRY`): that try was
measured another way than its pair.

## The rule, in the order the code tests it

The code is `boxes/keep_answer.py` (`keep`), applied by `boxes/decide.py`
(`decide`, with `answer_rule`), which every caller goes through. Its numbers
are in `boxes/decide_rules.py`. The
first row that applies decides. A candidate ends **kept**, **dropped** or
**undecided**, always with a reason.

| # | Test | Result (reason) |
|---|---|---|
| 1 | The golden audit found a call that names a place a held-out golden is kept, which it counts as a read (`recording.md`) | undecided (`golden_read`) |
| 2 | The base's check or the candidate's check is not valid (`measurement.md`, "The check does this part") | undecided (`check_invalid`) |
| 3 | Fewer than 2 candidate runs | dropped (`twice`) |
| 4 | The score: the pooled pass rate over the scored working questions does not rise, or net is 0 or less. Also when it has already lost: even if every pending try went the edit's way, it would not rise. There is no override | dropped (`score_rises`) |
| 5 | No held-out question broke: a holdout stable pass failed 2 or more tries with the candidate. This rule alone reports it, and it counts the questions and names none | dropped (`no_held_out_question_broke`) |
| 6 | The set has a holdout and the runs did not answer both groups | dropped (`both_splits`) |
| 7 | Something besides the model changed: judge, judge prompt, answerer, turn cap, effort | dropped (`one_change`) |
| 8 | With `--replay`: the replay changed rows | dropped (`rows_held`) |
| 9 | A golden doubted only with the edit decides it: net is above 0 without it and not with it, the holdout drops only on it, or it passed every try before and no try with the edit got a verdict | undecided (`doubted_golden`): a person repairs the golden first |
| 10 | A target short of its tries (3 a side, 5 when it is the only target), or a question that passed before failed with the candidate and has not had its reruns | undecided (`more_runs`), with the reruns said, a held-out question counted; after the last round, undecided (`targets_tried` or `regressions`) |
| 10a | Every target was set aside or held for repair, so nothing it aimed at could be compared, and no rule above failed. A loss elsewhere still drops it (row 4) | undecided (`aimed_not_compared`) |
| 10b | A target (an aimed-at question) had no verdict on any of as many tries with the candidate as it needs: out of turns every time, say. More of the same measures nothing | undecided (`aimed_unmeasured`) at once, with no reruns. `R decide` names the decision, the comparison, and each run's void reasons and transcripts for an agent to repair |
| 11 | A trigger fired (below) and no written reason of 20 characters or more was given; for a ton of movement, one that does not name each lost question by its id | undecided (`needs_reason`) |
| 12 | Otherwise | kept |

`eval.py accept` exits 0 when every rule holds, 1 when one fails, 3 when it
could not check, 4 when it needs more runs, and 5 when the result is
undecided. It also refuses two runs that are not two runs of one edit: the
same label named twice, the baseline named as a candidate, candidates whose
model content differs (`packageVersion.contentHash`, `packageSha` or
`modelSha` in run.json), or a named run that is not `complete`.

A set of one group (every question working, `sizing-a-set.md`) is a normal
case: rows 5 and 6 are not applicable, and the decision carries the note
"nothing checked for overfitting: this set has no holdout". The note never
blocks or weakens the result. The test group never decides.

**A golden the judge doubted.**

- A candidate run matched it: the golden was reachable, so the question
  counts by its results (`doubtedButMatched`) and no repair is started. When
  its tries then disagree it is unstable, and its finding says whose fix it
  is: the model when the answers differ, the rubric when the same answer was
  not judged alike (the eval-diagnose skill, "A question unstable across
  tries"). A base run's match does not clear it, since an edit can change
  what a golden means.
- Doubted on a base run too: the doubt came before the edit. The question is
  **held for repair** (`heldForRepair`), left out of every rule, and blocks
  only itself.
- Doubted only with the edit: it counts as the worst case for the edit, a loss
  when it was lost, and it is never rerun, a target included. A working
  question that passed every try before and now fails is a lost easy question the
  conductor explains, unless the decision already waits on its golden. If the
  edit is kept anyway, the question is held for repair with the reason
  "doubted only with the edit". When the decision hinges on it, row 9 applies.

**A held-out question is counted, never named.** You conduct the run and write
the next edit, so nothing you run says which held-out question broke, was
short of tries, lost its verdict or has a doubted golden: `R decide`,
`eval.py accept`, `attempts.jsonl`, `R check` and `flip_table.py` say how
many. What needs the ids takes them itself: `R decide` and `R measure --rerun`
rerun them, `eval.py run --rerun <result> --rerun-side baseline|candidate`
does it outside a workflow run, and the repair agent reads them in the result
file `R` names. The stored decision and the history app keep the ids for a
person. Do not look them up there or in the result file.

Never net a doubted golden against other flips. Settle it first
(`repair-agent.md`, or `golden-side-door.md` for a set kept as files).

A target that passed every try is **solved**; one that passed some is
**open**. Their pass rate is reported, and does not decide.

## When it asks for your judgement

The script has already applied the rule above. This section is the part left
to you. Any of these triggers makes `R decide` refuse to record **kept** until
someone writes one explanation of at least 20 characters with
`R decide --explain "..."`. With nobody there to write it, the candidate is undecided (`needs_reason`), never kept:

- **a ton of movement:** net is above 0 and lost is at least net
  (`CHURN_LOST_PER_NET`). +200/-199 fires; +100/-2 and +12/-4 do not. This
  is judgement, not a number: `R decide` hands you every question gained
  and lost, and the explanation must defend each lost question by its id,
  or you reject the edit (`decide_rules.reason_missing`);
- **a lost easy question:** a working stable pass regressed;
- **an easy question went unsure:** a stable pass was neither on 2 or more
  candidate tries;
- **a lost critical question:** its case has the tag `critical`;
- **a flip:** it fails 2 or more tries of a question an earlier kept edit of
  this target gained, or passes every try of one an earlier kept edit lost.
  `R decide` names that edit.

Write one explanation for the edit: what changed in the model's behaviour,
and why the gains outweigh the losses. For a ton of movement it names each
lost question and why its loss is acceptable. First look at the lost
questions: their verdicts in `R show` and what diagnose wrote about them. Never
open a run's answer files or stored answer rows: the golden audit counts them as
a read of a held-out golden. Started by `R decide` with a request (unattended),
judge from the request alone and reply with the prompt's JSON: an explanation,
or a rejection, which `R` records as `R reject --reason trade`. Then decide:

- **Is the loss the edit's,** or a cut-off answer, a question with its own
  unstable finding, or a wrong golden? Say which, from the verdicts and the
  diagnosis.
- **Is the trade worth it?** A large net with a few real losses usually is.
  An edit that reshuffles which questions pass usually is not:
  `R reject --reason trade`.
- **Does it flip an earlier edit?** Edits that fix and break one question in
  turn oscillate. Usually reject, or say what is different this time.
- **Did it lose a critical question?** A strong reason to reject, even with a
  positive net. Keep it only when you can say why the loss is not the edit's:
  a cut-off answer, or a wrong golden.

Losses below the triggers need no explanation; they are still listed. When
candidates tried the same targets, prefer the best net, all else equal:
`R decide` prints the nets of this run's candidates that share a target.

## When it cannot decide yet

`R decide` answers **more runs needed**, saying what to rerun on each model: a
target short of tries, and a question that passed before and failed with the
candidate. Each round reruns each question as many more times as it needs, at
most 3 a side (`decide_rules.rerun_plan`), then decides again. After 2 rounds
it decides on what is there: what is still short of tries leaves the
candidate undecided, not dropped.

`R decide` runs the reruns itself when it can serve each model: with `$R_SERVE`
set (a command; `{side}` is `candidate`, the edit of candidate `{candidate}`
with every kept edit beneath it, or `baseline`, the model before any edit of
the run; a base that holds kept edits is served as `candidate` with the newest
kept edit's id), `[optimize] serve` in
eval.toml, or `[model] repo`, where it records the model's files when the
candidate opens and writes back the side it needs. It checks the run's budget
first. Otherwise it prints how many reruns to run, and you serve each model
and run `R measure --rerun`. `R decide --no-auto` always leaves them to you.
Under `eval.py optimize` nobody can do that, so the candidate is undecided
(`reruns_not_served`) and the message says what to set.

Rerunning is measurement, never the fix (`../workflows/improve-quality.md`,
2.1).

**The confirm check cannot always decide either.** Its rule
(`decide_rules.confirm_quality`) reads each condition as held, failed or not
read. A condition it could not read is never read as held: the check is then
**undecided**, neither kept nor dropped, and its reason says what evidence is
missing.

- A held-out question passed every try before and failed with the edits, and
  had too few tries before to say it always passed (`held_out_short`). The
  baseline check runs twice and a stable pass needs 3 tries. `R decide` reruns
  those questions on the model before the edits, inside the same 2 rounds,
  when it can serve each model, and decides again. A third pass means the
  question broke and the edits are dropped. A fail means it never always
  passed. Still short after 2 rounds, it stays undecided. You see the counts,
  never the ids or the answers.
- A question the edits aimed at got no verdict on any try with them
  (`aimed_unmeasured`): every try was void, or the check left it out. The
  evidence must hold what the edits aimed at, so nothing is confirmed without
  it. Read why each try was void, then measure the confirm check again. Edits
  kept at search that an answer check covers are held to their own aims.
- A held-out question passed every try before and got no verdict on any try
  with the edits (`held_out_unmeasured`). Nothing says it held, and more of
  the same tries measure nothing: read why each try was void, then measure
  the confirm check again.
- The holdout or the score hinges on a doubted golden (`doubted_golden`): a
  person repairs it first.
- Whether the score rose could not be read (`score_unread`), or, for edits
  kept at search, a question that passed before got no verdict with them
  (`regressions`).

An undecided confirm check confirms nothing. The kept edits stay kept and not
confirmed, `R pr` refuses them, and `R show` and `R end` say so.

## Reopening a decided candidate

A dropped or undecided candidate can be decided again on the runs it already
has, when the keep rule's version (`KEEP_RULE_VERSION` in
`boxes/keep_answer.py`) is newer than the one that decided it, or a golden the
decision read was repaired since:

    R candidate --reopen <candidate> --why "<what changed, and where>"

An edit that a check of several edits dropped (a confirm check, or an
answer-phase candidate's check over the edits kept at search) is reopened
the same way, with no rule or golden changed: it is kept again, not confirmed, and
waits for its own confirm check. Put its edit in the model's files before
you open another candidate. Reopen one edit, or a half, to find which one
lost the question. Each such confirm check is an answer check counted under
`--max-tries`. An edit confirmed again on its own and dropped is not reopened.

Otherwise `R` refuses. A candidate closed with `R reject` was never decided by
the rule, so it is not reopened. After a decision that held a doubted golden,
`R decide` repairs it when an agent is set (`repair-agent.md`, "When R starts
the repair agent itself") and says when the candidate can be decided again.
With no candidate open, `R decide` and `R show` name each candidate that can
be reopened, and why.

The reason is stored on the candidate's `reopened` event and in its notes.
Its runs are judged again on any repaired question, `R decide` asks only for
the tries still missing, and a new decision round is written. The old
decision stays in the history.
