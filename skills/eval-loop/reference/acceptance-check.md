<!-- How to decide whether ONE edit stays. Read this before accepting or reverting anything. -->

# The acceptance check

## The acceptance check (inside improve)

You own the acceptance check. The improver does not accept its own edit.

**Before any of it: is the answer key still valid?** An edit that changed what
an entity means can have moved goldens for cases nobody was working on, and a
rerun against a stale key measures nothing -- it reads as a win or a regression
with equal confidence and neither is real. `skill:eval-improve` Step 4 reports
these as `golden_suspect` on the candidate; the judge reports its own doubts as
`gold_status`. **An unadjudicated one counts as the edit's loss where it was
lost, and halts the acceptance check when the decision hinges on it** (net
above 0 only without it, or a holdout drop only on it). When the edit is kept
anyway, the question is held for repair (`heldForRepair`, reason "doubted only
with the edit"). Two exceptions. A judge's doubt on a golden that a candidate run matched: the
key was reachable, so the doubt is the model's ambiguity, and the case counts
by its results (`doubtedButMatched` in the result). A baseline run's match
does not clear it, since an edit can change what a golden means. And a doubt
the judge also raised on a baseline run: it came before the edit, so the
question is held for repair (`heldForRepair`), left out of every rule, and
blocks only itself. Settle
each through the golden side door (repair it, or dismiss it explicitly), and
only then re-answer. In an optimize workflow `R repair` numbers the new
`goldenRevision` from storage; by hand, increment it yourself. Do not net a suspect golden
against the flip count; an uncertain key is not noise you can average out.

Cheap and deterministic, every edit:

1. A compile check (scope `file` for an edit, `package` if importers must
   survive). Where a check at `append` answers 403
   `INHERITED_FILTER_UNVERIFIED` (a Publisher bug on a source imported from a
   file whose base has a `where:`), check at `file` instead, and say so.
2. Save, then `eval.py publish` (or `eval.py experiment start <name>` to serve
   it beside the main package). It publishes, confirms the package is not
   serving a stale model, and builds anything persisted.
3. Replay stored final queries from previously-passing cases. They must still
   execute, and a judge must still call them a match. `eval.py query-replay
   --from <stored replay> --baseline <stored replay>` does it: a query whose
   rows are unchanged needs no judge, and the ones it lists as changed or
   erroring go to the judge against their goldens. Build the package's
   materializations first if it persists anything, since a reload unbinds
   them (`query-performance.md`).
4. A *fresh* blind re-answer of the affected question. The fix must be
   discoverable, not merely possible. The improver writing the query it
   already knows proves only that the edit exists.

Acceptance rules (replacing any vague "results improve"). `eval.py accept --run
<a> --run <b>` checks the ones a script can decide, against `--baseline record`
by default, and prints the checkpoint message. The rule is
`keep-rule.md`: gains and losses over every dev question decide,
net must be above 0, the holdout must not drop, and a lot of movement, a lost
stable pass or a lost critical question asks you for judgement (`explain` in
the result). Exit 4 asks for reruns (`rerun`); with `--final`, too few
tries is `inconclusive` (exit 5), not a rejection. The `test` split decides
nothing. The judge's doubts about a key stay yours.

The result names every question it read, with its role, its failures of
attempts on each side, and whether it was gained or lost. `R decide` stores
each round as a `decision` row and a `decision_question` row per question.
The history app shows those rows; it never works the rule out again.

Every check that decides (accepted, rejected or inconclusive) is appended to `<set>/attempts.jsonl`: the
edit (`--what`, `--patch`), the issue (`--issue`), the cases it aimed at, the
rule it failed and a one-line `--lesson`. The improve step reads that file, so
give it the patch and a lesson. A rejected edit that nobody recorded is an
edit somebody will pay to reject again.

"Nothing but the model changed" covers the judge, its prompt, the answerer, the
turn cap and the effort: a run at `--max-turns 40` against a record made at 30
is two changes. The two runs must be two runs of one edit: the same label
named twice, the baseline named as a candidate, or candidates whose model
content differs (`packageVersion.contentHash`, `packageSha` or `modelSha` in
run.json), is refused. So is any named run, candidate, baseline or `--aa`, that
is not `complete`. A target case whose question or key changed since the
baseline is set aside and listed, not counted as fixed. It exits 0 when every
rule holds, 1 when one does not, 3 when it could not check at all, 4 when it
needs more runs and 5 when it is inconclusive.

- **Per case.** Read `lost` and `regressions`, not only the net. Name the
  lost qids, and any explanation, in the checkpoint commit message.
- **What counts as a try.** Here every verdict is a try and anything but
  `match` is a failure, `near_match` and `needs_human` included, because a
  target must pass outright (`scripts/boxes/keep_answer.py`). A null verdict
  is no try. This is the keep rule's own count: the pass rate a run or a check
  prints leaves `near_match` and `needs_human` out (`scripts/boxes/score_rules.py`).
- **Both splits.** The acceptance check runs the affected dev cases AND the holdout
  slice. Diagnose and improve never saw holdout; that is what makes its delta
  evidence rather than memorization. Name the affected cases as a slice in
  `slices.json` before the run (`skill:eval-diagnose` proposes one per
  cluster), and pass `--slice` to `run_baseline.py` and `flip_table.py`, so
  the cases are fixed in writing before any verdict exists.
- **Against the stored baseline.** The affected cases need not be re-run
  before the edit when a full run of the parent model already scored them
  (`--baseline record`, the newest, pulled from the team's store when there is
  one). A set edit since then does not void it: the changed cases are set
  aside and the rest compare:
  `flip_table.py --a <full-run> --b <post-edit> --set <set> --slice <name>`.
  A case whose question or key changed since is set aside, not compared.
- **Twice.** An improvement must survive a second independent run with fresh
  blind answerers before acceptance. A delta that appears once and vanishes
  on re-run was answerer or judge variance, not a fix.
- **Every quality edit takes the full rules above**, a documentation edit
  included. A `get_context` probe that now returns the entity is evidence for
  the diagnosis, not a way to keep the edit: `R decide` keeps an edit only on
  measured runs. Enough affected cases must be measured to clear the
  flip-count bar in Measurement.
- **Speed edits** (`#(rollup)`, `#(materialize)`, `#(extract)`, or `#@ persist`
  on a view or named query, made only after the user approves each one) accept on a query replay instead of an answer run: build,
  replay every stored query that reads the changed source. The edit is
  refused when any row changes or a query fails, goes missing or is cut off,
  and when any one query is slower by more than the latency band (and 10 ms).
  It is left undecided when the replay measured nothing it can trust, or
  its comparison could not be read. Otherwise it is kept: nothing requires
  a query to get faster, and no written reason is asked for. Check the timings and the path report
  yourself: the queries it was made for should be faster, and answered by
  the new table.
  `query-performance.md` has the steps. A speed edit that also renames a field
  or changes a doc is two edits, and the second takes the rules above.
- A definition you probed and found wrong, then corrected, still takes the
  full rules. Write what the probe showed in the `R decide --explain` reason
  when a trigger asks for one, and in the checkpoint commit message.
- **Package-skill edits (`class: skill`) get the full rules too.** Nothing
  deterministic proves an agent read a guide and behaved differently, so the
  only evidence a skill edit has is a fresh blind re-answer: both splits,
  twice, clearing the flip-count bar. A guide is prompt text written next to
  the case it failed, and is the easiest artifact in this loop to overfit.

  Read the diff before measuring it, too. A guide that names the case, quotes
  its expected number, or encodes the shape of one question fails the expert
  test in `skill:eval-improve` and is rejected without a run.

Write the `acceptance_check` event (decision, class, baseline and final run ids,
regressions, holdout delta, reason) BEFORE any commit, so a rejected
direction leaves a record. On reject: revert the files (`git checkout --`
or `git restore`) and reload. On accept: `issue_status: fixed` for what the
edit actually closed, **then checkpoint**.
