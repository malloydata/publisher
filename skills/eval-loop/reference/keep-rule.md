# The keep rule (quality)

`../workflows/concepts.md`, "The keep rule", in full.

> Look at gains and losses, and typically pick the best net result, but if
> there is a ton of movement, or bad failures or losses on easy or critical
> questions, then use judgement.

`R decide` runs `eval.py accept`: it checks the numbers, you judge.

## What is counted

Every run of the base ("Selection" there) is one side, every run
of the candidate the other. A near_match is a failure; a try with no verdict counts
on neither side. The **score** covers every dev question both sides scored,
targets included. Per question, compare the share of tries that passed:

- **gained:** a larger share with the candidate;
- **lost:** a smaller share;
- **net:** gained minus lost.

Every lost question is listed, in the result, the decision row and the
history app. A **stable pass** passed every one of 3 or more base tries. It
**regresses** when it fails 2 or more candidate tries. One that fails once is
rerun to 6 tries, and one failure in 6 is noise.

## What the script enforces

These are honesty guards, and only these reject on their own:

- **Net is above 0**, and the pooled pass rate over the scored dev questions
  rises. A drop rejects, whatever the targets did.
- **The holdout does not drop:** no holdout stable pass regresses. It is
  checked per question, not as a pooled rate, which one noisy failure would
  lower.
- **An explanation when a trigger fires** (below).

A set of one group (every question working, `reference/sizing-a-set.md`) has
no holdout: the holdout checks are skipped, and the result says "No holdout:
this set has one group". Net over all questions decides, with the same
triggers.

These also reject on their own:

- **Two candidate runs at least.** One run can be luck.
- **Both checks are valid.** The baseline's check and the candidate's must
  each have finished as VALID. A check that was abandoned or never finished
  decides nothing, and the edit is not kept on it.
- **Dev and holdout both answered**, when the set has a holdout.
- **Only the model changed:** the same judge, judge prompt, answerer, turn
  cap and effort.

A key the judge doubted, and no candidate run matched:

- **Doubted on a base run too.** The doubt came before the edit. The
  question is **held for repair**, left out of every rule, and blocks only
  itself.
- **Doubted only with the edit.** It counts as the worst case for the edit:
  a loss when it was lost, and it is never rerun. The other rules decide as
  usual. If the edit is kept anyway, the question is held for repair with
  the reason "doubted only with the edit", and `R decide` prints it. Repair
  its key, and a person reviews it.
- **The decision hinges on it.** Net would be above 0 without it and is not
  with it, or the holdout drops only on it. Then the check halts and says
  so. Repair the key before you decide.

Each target needs 3 tries a side, 5 when it is the only target, before
`R decide` decides. Their pass rate is reported, and does not decide. A
target that passed every try is **solved**; one that passed some is **open**.

## When it asks for your judgement

Any of these makes `R decide` refuse to record **kept** until you write one
explanation with `R decide --explain "..."`:

- **a ton of movement:** lost is at least net (`CHURN_LOST_PER_NET` in
  `accept.py`). +200/-199 fires; +100/-2 and +12/-4 do not;
- **a lost easy question:** a dev stable pass regressed;
- **a lost critical question:** its case has the tag `critical`;
- **a flip:** it fails 2 or more tries of a question an earlier kept edit of
  this target gained, or passes every try of one an earlier kept edit lost.
  `R decide` names that edit, from the stored decision rows (this run's, and
  every earlier run's with local storage).

One explanation for the edit, not one per question: what changed in the
model's behaviour, and why the gains outweigh the losses. First read a sample
of the lost questions' answers. Then consider:

- **Is the loss real,** or noise (a cut-off answer, a judge that flips) or a
  wrong key? Say which, from the answers.
- **Is the trade worth it?** A large net with a few real losses usually is.
  An edit that reshuffles which questions pass usually is not:
  `R reject --reason trade`.
- **Does it flip an earlier edit?** Edits that fix and break one question in
  turn oscillate. Usually reject, or say what is different this time.
- **Did it lose a critical question?** A strong reason to reject, even with a
  positive net: losing a must-get-right "what is revenue" by over-fitting to
  a complicated question. Keep it only when you can say why the loss is not
  real: noise, or a wrong key.

Losses below the triggers need no explanation. They are still listed. When
candidates tried the same targets, prefer the best net, all else equal:
`R decide` prints the nets of this run's candidates that share a target.

## When it cannot decide yet

`R decide` answers **more runs needed**, naming what to rerun on each model:
a target short of tries, and a question that passed before and failed with
the candidate. Each round reruns them 3 times on each model, then decides again.
After 2 rounds it decides on what is there: a score that rose with too few
target tries is **inconclusive**, not a rejection.

`R decide` runs the reruns itself when it can serve each model: with
`$R_SERVE` set in the environment (a command; `{side}` is `candidate` or
`baseline`), or with `[model] repo`, where it records the model's files when
the candidate opens and when it is first decided, and writes back the side
it needs. It checks the run's budget first, then decides. Otherwise it
prints how many reruns to run, and you serve each model and run `R measure
--rerun` yourself. `R decide --no-auto` always leaves them to you.

Rerunning is measurement, never the fix (`../workflows/improve-quality.md`, 2.1).
The test split never decides. A set with no test group, the usual case under about 100
questions (`sizing-a-set.md`), is decided the same way.

## Reopening a rejected candidate

A rejection can rest on something that later changes: the keep rule itself,
or a key the judge doubted and someone then repaired. Then the edit can be
decided again on the runs it already has:

    R candidate --reopen <candidate> --why "<what changed, and where>"

`R` allows it only when the keep rule's version (`KEEP_RULE_VERSION` in
`accept.py`) is newer than the one that decided it, or a key of a question
the decision read was repaired after the decision. Otherwise it refuses:
running the same decision again is not a reason. A candidate closed with
`R reject` was never decided by the rule, so it is not reopened.

You do not have to spot this yourself. After a decision that held or halted
on a doubted key, `R decide` repairs the key when an agent is set
(`repair-agent.md`, "When R starts the repair agent itself") and then says
when the candidate can be decided again. With no candidate open, `R decide`
and `R show` name each rejected candidate that can be reopened, and why.

The reason and what changed are stored on the candidate's `reopened` event
and in its notes. Its runs are judged again on any repaired question, under
the new key. Then `R decide` reads its check and reruns again, asks only for
the tries still missing, and writes a new decision round. The old rejection
stays in the history.
