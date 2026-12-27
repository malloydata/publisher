# Optimize quality

Read `concepts.md` first.

**Goal:** the whole quality loop in one workflow run, on the questions people
actually asked: take them from the logs, measure the target on them, and try
model edits that answer them better.

This workflow adds no steps of its own. It runs three workflows from this
folder, in order, inside one workflow run (`R begin` keeps the run open from
one to the next). Follow each file as written, with the changes below. An
objective other than the default (`improve-quality.md`, "The objective") goes
on the first `R begin`, the one that opens the run.

1. **`sample-logs.md`**, whole. Its last step says to go on to
   `measure-quality`; go on to step 2 here instead.
2. **Enough to improve on?** Count the set's cases that have a golden a
   run can score (`EVAL check --set <set>` prints the counts; read the
   counts, never the cases). Then:
   - **10 or more:** follow `improve-quality.md` from its step 1, which
     checks each search edit by search first, with no answer run paid for. Its baseline check
     is this run's quality number: report it as `measure-quality` would.
     Its step 6 rebuilds the history app.
   - **Fewer than 10:** follow `measure-quality.md` from its step 2 (skip
     its step 1: the logs were sampled in step 1 here). Try no candidate:
     too few questions cannot tell a kept edit from noise.
3. Rebuild the history app once, at the end, as the workflow you followed
   in step 2 says. Do not rebuild it after `sample-logs`.

**Reply:** first, this run's page in the history app. Then what
`sample-logs` reports, which branch step 2 took and the count that decided
it, and then the reply of the workflow you followed in step 2. Give two
numbers, each with its label, and never one in place of the other:

- **Recently asked** (the quality of what people asked): the baseline
  check's row of `recently_asked -> by_check`, which you run when you
  rebuild the app: "k of N recently asked questions passed (holdout and
  test, L% to H%)", the share of the window's asks they hold, and the test
  split figure beside it. With no asks in the window it is the test split,
  and say so.
- **Improve result** (what the kept edits did): the confirm check's test
  split against the baseline check's, with both ranges; or, with no confirm
  check, the last kept candidate's check. None when nothing was kept.
