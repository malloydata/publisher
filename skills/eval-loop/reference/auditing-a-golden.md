<!-- How to tell whether a golden you doubt is wrong, before you change it. Read it before repairing more than one golden, or a golden someone else authored. -->

# Auditing a golden

This page says how to know a golden is wrong. What to do then is
`repair-agent.md` (with `R`) or `golden-side-door.md` (a set kept as files).
A golden can be wrong, and not rarely; and an auditor working from the
rubric's text records the wrong cause most of the time.

> **You cannot audit a golden from the golden's text. Open the artifacts and
> re-run the data.**

## Never change the question

The question is what a person asked. Only the golden is arguable.

- When the model or its docs pick a reading, the question is not ambiguous: it
  tests whether that reading is followed. Leave it.
- A question with two fair readings that nothing in the model picks is not
  reworded either. The fix is in the model: a doc that names the default, or
  docs that say what each version counts. With no default, a right answer
  gives each version, labelled, and asks which was meant (`skill:eval-judge`
  rule 13), so the rubric accepts that answer.
- The repair agent rewords a question only when it is wrong: it names
  something that does not exist, or says something false about the data.
  Anyone else holds a doubtful question for a person (`R repair --hold`, or
  `BAD-QUESTION` per `skill:eval-diagnose`). Never edit a question by hand.

`skill:eval-import` stamps `questionSha` at import, and `verify_goldens.py`
compares it with the question on every audit and before every run, as a hard
finding. A set with no stamp is unguarded: the check is you, reading the file
it arrived as.

## The order to read in

For each case you are considering. Do not skip to step 5.

1. **The judge's full reason, not the verdict.** The reason often names the
   cause, including when the cause is the harness (for example, the judge
   hedged because it could not re-execute the query). Count the judge citing
   its own constraints across the run.
2. **The answer itself,** not the verdict's summary of it.
3. **Every query the attempt ran, in order.** The trajectory shows whether the
   answer was reached honestly, or by luck.
4. **Re-run the data yourself,** against the version the run measured
   (`--scope env/package@version`; an omitted version resolves to the latest)
   and through the source the attempt used. Another source can give another
   fact.
5. **Only now classify, then decide.**

## Four ways a golden goes wrong

**A. It names something that does not exist**: a tool, a render tag, a field,
a convention. Check by grep and by the answerer's granted tool list. Fix: name
the mechanism the model does offer.

**B. It grades the mechanism, not the outcome.** The clause names a query
construct (`group_by`, an aggregate, a join path), a render tag, or one
source, and fails correct answers that arrive another way. Fix: rewrite it as
the observable consequence. First confirm the other mechanism is sanctioned by
a line in the model's documentation; if it is not, the clause is right.

**C. It is impossible against this data.** No answer can satisfy it. Check by
running the clause as written, literally. Fix: require the outcome and let the
answerer find the route. Record the measurement.

**D. It is ambiguous, and the judge can read it two ways.** The sign is a
verdict that flips across runs on an identical final query. Fix: give numeric
endpoints a tolerance, say which artifact is judged (the rows shown or the
rows claimed), and delete a clause that restates another: a judge reads a
restatement as an extra requirement.

## When the golden and the model are out of step

**A model fix can invalidate a golden.** A rubric that explains a trap usually
quotes the model ("this measure counts line items despite its name"), and the
sentence is false once the model is fixed. A model fix can also move a
golden's value without touching the data, when a dimension is defined in terms
of the measure you fixed. A truth-package check cannot catch either, because
it re-derives values from sources independent of the model. So after any model
edit, re-read the rubrics of every case that names an entity you touched.

`verify_goldens.py --model <model tree>` checks the mechanical part: it flags a
rubric asserting a definition other than the model's `X is <expr>`, and an
entity id that names a field the package does not have (which would score a
retrieval miss on every run). Pass `--model` on every run: `eval.py check`
step 2a and `improve.py` pass it, `run_baseline.py` does not, so run 2a before
each arm. A `requiredAnyOf` group naming the ids of two package versions
passes when one resolves. An unknown `acceptable` id or a `mustNotUse` veto on
a missing field is reported for review, not failed.

**A golden must match the state the model is in.** A golden that holds a value
asserts the value can be obtained. If the model has no trace of the concept,
the verdict stops being a measurement. A coverage case has two states, each
with its own golden:

1. **Before the model defines the concept:** `coverage: absent`,
   `golden.kind: unanswerable`. The pass is a refusal that names what is
   missing; inventing boundaries is `no_match`.
2. **After improve adds it:** replace the golden with the real value, through
   the repair path. A refusal is now a failure.

Never one case straddling both: that is what produces a verdict that flips,
and no rubric wording fixes it.

Either finding is `BAD-GOLDEN`, and goes to repair. Never let it reach
improve: the model is right, and an edit would be damage.

## Before you relax a clause

A relaxation makes the test easier, and the auditor is usually the party whose
model is tested. It needs one of:

- the data, run against the pinned version and the attempt's source, showing
  the clause cannot be met;
- a line of the model's documentation that sanctions what the clause forbids,
  quoted with its file and line;
- proof the referenced thing does not exist: a grep, or the granted tool list.

"This seems over-strict" is not a reason. If the note cites no measurement,
nothing was audited.

## Rule out the other owners first

`skill:eval-diagnose` owns the owners. A clause that needs knowledge no model
could carry (a setting chosen when a report was created) is `agent-skill`, not
a bad golden. A harness defect (the judge could not re-execute, the index
served another build, the answerer had fewer tools than production) is not an
owner: it invalidates the run. Fix the harness and re-score before touching
any golden.

## Record the measurement

Each changed golden carries a note naming what was measured, against which
version and through which source. Record reverts, and record a finding you
rejected because the golden was right. The reason lives on the case, once;
the commit that bumps `datasetVersion` says which cases moved.

## If the set came from someone else

- Keep the file as it arrived in `evals/<set>/as-received/`
  (`skill:eval-import`, step 1), and check every question and clause against
  it at import, before any repair.
- Report **N of M goldens changed**, and which.
- Send the disagreements back with the original text quoted, grouped by kind,
  with settled defects apart from open questions.

## Checklist

```
[ ] Question matches its questionSha and the file it arrived as   (if not: revert, always)
[ ] Read the judge's full reason, not the verdict
[ ] Read the answer itself
[ ] Read every query in order
[ ] Re-ran the data: pinned version, the attempt's source
[ ] Ruled out model / agent-skill / retrieval owners, and harness defects
[ ] Classified: nonexistent reference / mechanism / impossible / ambiguous
[ ] Relaxation backed by a measurement or a quoted doc line
[ ] Note records the measurement, the source and the version
[ ] datasetVersion bumped, and the ledger change committed per repair
```
