# The keep rule (quality)

`../workflows/concepts.md`, "The keep rule", in full.

> Look at gains and losses, and typically pick the best net result, but if
> there is a ton of movement, or bad failures or losses on easy or critical
> questions, then use judgement.

`R decide` runs `eval.py accept`: it checks the numbers, you judge.

## What is counted

Every run of the base ("Selection" there) is one side, every run of the
candidate the other. Each try of a question is a pass, a fail or neither (a
near match, or judges that were not sure). Neither is in no rate and is
never a regression; a try with no verdict is not a try. The **score** covers
every dev question both sides passed or failed at least once, targets
included. Per question, compare the share of passes among passes and fails:

- **gained:** a larger share with the candidate;
- **lost:** a smaller share;
- **net:** gained minus lost.

Every lost question is listed, in the result, the decision row and the
history app. A **stable pass** passed every one of 3 or more base tries. It
**regresses** when it FAILS 2 or more candidate tries. One that fails once is
rerun to 6 tries, and one failure in 6 is noise. (`boxes/compare_rules.py`.)

## The rule, in the order the code tests it

The code is `boxes/decide_rules.py` (`decide_quality`) over
`boxes/keep_answer.py` (`keep`); its numbers are in `decide_rules.py`. The
first row that applies decides. A candidate ends **kept**, **dropped** or
**undecided**, always with a reason.

| # | Test | Result (reason) |
|---|---|---|
| 1 | An agent read a held-out golden (the golden-read check) | undecided (`golden_read`) |
| 2 | The base's check or the candidate's check is not VALID | undecided (`check_invalid`) |
| 3 | Fewer than 2 candidate runs | dropped (`twice`) |
| 4 | The score: the pooled pass rate over the scored dev questions does not rise, or net is 0 or less. Also when it has already lost: even if every pending try went the edit's way, it would not rise | dropped (`score_rises`) |
| 5 | A holdout stable pass regressed | dropped (`holdout_held`) |
| 6 | The set has a holdout and the runs did not answer both groups | dropped (`both_splits`) |
| 7 | Something besides the model changed: judge, judge prompt, answerer, turn cap, effort | dropped (`one_change`) |
| 8 | With `--replay`: the replay changed rows | dropped (`rows_held`) |
| 9 | A golden doubted only with the edit decides it: net is above 0 without it and not with it, or the holdout drops only on it | undecided (`doubted_golden`): a person repairs the golden first |
| 10 | A target short of its tries (3 a side, 5 when it is the only target), or a question that passed before failed with the candidate and has not had its reruns | undecided (`more_runs`), with the reruns named; after the last round, undecided (`targets_tried` or `regressions`) |
| 11 | A trigger fired (below) and no written reason of 20 characters or more was given | undecided (`needs_reason`) |
| 12 | Otherwise | kept |

A set of one group (every question working, `reference/sizing-a-set.md`) has
no holdout: rows 5 and 6 are skipped, and the result says "No holdout: this
set has one group".

A golden the judge doubted, and no candidate run matched:

- **Doubted on a base run too.** The doubt came before the edit. The
  question is **held for repair**, left out of every rule, and blocks only
  itself.
- **Doubted only with the edit.** It counts as the worst case for the edit:
  a loss when it was lost, and it is never rerun. If the edit is kept
  anyway, the question is held for repair with the reason "doubted only
  with the edit". When the decision hinges on it, row 9 applies.

A target that passed every try is **solved**; one that passed some is
**open**. Their pass rate is reported, and does not decide.

## When it asks for your judgement

Any of these makes `R decide` refuse to record **kept** until you write one
explanation of at least 20 characters with `R decide --explain "..."`. With
nobody there to write it (the nightly routine), the candidate is undecided
(`needs_reason`), never kept:

- **a ton of movement:** net is above 0 and lost is at least net
  (`CHURN_LOST_PER_NET` in `boxes/decide_rules.py`). +200/-199 fires;
  +100/-2 and +12/-4 do not;
- **a lost easy question:** a dev stable pass regressed;
- **an easy question went unsure:** a stable pass was neither on 2 or more
  candidate tries;
- **a lost critical question:** its case has the tag `critical`;
- **a flip:** it fails 2 or more tries of a question an earlier kept edit of
  this target gained, or passes every try of one an earlier kept edit lost.
  `R decide` names that edit, from the stored decision rows (this run's, and
  every earlier run's with local storage).

One explanation for the edit, not one per question: what changed in the
model's behaviour, and why the gains outweigh the losses. First read a sample
of the lost questions' answers. Then consider:

- **Is the loss real,** or noise (a cut-off answer, a judge that flips) or a
  wrong golden? Say which, from the answers.
- **Is the trade worth it?** A large net with a few real losses usually is.
  An edit that reshuffles which questions pass usually is not:
  `R reject --reason trade`.
- **Does it flip an earlier edit?** Edits that fix and break one question in
  turn oscillate. Usually reject, or say what is different this time.
- **Did it lose a critical question?** A strong reason to reject, even with a
  positive net: losing a must-get-right "what is revenue" by over-fitting to
  a complicated question. Keep it only when you can say why the loss is not
  real: noise, or a wrong golden.

Losses below the triggers need no explanation. They are still listed. When
candidates tried the same targets, prefer the best net, all else equal:
`R decide` prints the nets of this run's candidates that share a target.

## When it cannot decide yet

`R decide` answers **more runs needed**, naming what to rerun on each model:
a target short of tries, and a question that passed before and failed with
the candidate. Each round reruns each question as many more times as it
needs, at most 3 a side (`decide_rules.rerun_plan`, the same in the nightly
routine), then decides again. After 2 rounds it decides on what is there:
what is still short of tries leaves the candidate undecided, not dropped.

`R decide` runs the reruns itself when it can serve each model: with
`$R_SERVE` set in the environment (a command; `{side}` is `candidate` or
`baseline`), `[optimize] serve` in eval.toml, or `[model] repo`, where it
records the model's files when the candidate opens and when it is first
decided, and writes back the side it needs. It checks the run's budget
first, then decides. Otherwise it prints how many reruns to run, and you
serve each model and run `R measure --rerun` yourself. `R decide --no-auto`
always leaves them to you. Under `eval.py optimize` nobody is there to do
that, so the candidate is undecided (`reruns_not_served`) and the message
says what to set.

Rerunning is measurement, never the fix (`../workflows/improve-quality.md`, 2.1).
The test split never decides. A set with no test group, the usual case under about 100
questions (`sizing-a-set.md`), is decided the same way.

## Reopening a decided candidate

A dropped or undecided candidate can rest on something that later changes: the keep rule itself,
or a golden the judge doubted and someone then repaired. Then the edit can be
decided again on the runs it already has:

    R candidate --reopen <candidate> --why "<what changed, and where>"

`R` allows it only when the keep rule's version (`KEEP_RULE_VERSION` in
`boxes/keep_answer.py`) is newer than the one that decided it, or a golden of a question
the decision read was repaired after the decision. Otherwise it refuses:
running the same decision again is not a reason. A candidate closed with
`R reject` was never decided by the rule, so it is not reopened.

You do not have to spot this yourself. After a decision that held a doubted golden, or was left undecided
on one, `R decide` repairs the golden when an agent is set
(`repair-agent.md`, "When R starts the repair agent itself") and then says
when the candidate can be decided again. With no candidate open, `R decide`
and `R show` name each dropped candidate that can be reopened, and why.

The reason and what changed are stored on the candidate's `reopened` event
and in its notes. Its runs are judged again on any repaired question, under
the new golden. Then `R decide` reads its check and reruns again, asks only for
the tries still missing, and writes a new decision round. The old rejection
stays in the history.
