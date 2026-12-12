<!-- The checks every edit takes before the keep rule decides it. The rule itself is keep-rule.md. -->

# The acceptance check

You own the acceptance check. The improver never accepts its own edit. The
keep rule that decides it, with every number, is `keep-rule.md`; this page is
the checklist around it.

**First, are the goldens still valid?** An edit that changes what an entity
means can move goldens nobody was working on. `skill:eval-improve` Step 4
reports those as `golden_suspect`, and the judge reports its own doubts as
`judge_doubt`. Settle each (`repair-agent.md`, or `golden-side-door.md` for a
set kept as files) before you re-answer. How a doubted golden counts in the
decision is in `keep-rule.md`.

Every edit, in order:

1. **Compile.** Scope `file` for an edit, `package` if importers must survive.
   Where `append` answers 403 `INHERITED_FILTER_UNVERIFIED` (a Publisher bug on
   a source imported from a file whose base has a `where:`), check at `file`
   and say so.
2. **Publish.** Save, then `eval.py publish` (or `eval.py experiment start
   <name>` to serve it beside the main package). It publishes, confirms the
   package is not stale, and builds anything persisted.
3. **Replay stored queries.** The stored final queries of cases that passed
   must still run, and still match. `eval.py query-replay --from <stored
   replay> --baseline <stored replay>` does it: a query whose rows are
   unchanged needs no judge, and the ones it lists as changed or failing go to
   the judge. Build the package's materializations first if it persists
   anything (`query-performance.md`).
4. **A fresh blind re-answer** of the affected questions, working and holdout,
   twice. The fix must be discoverable, not merely possible. Name the affected
   cases as a slice in `slices.json` before the run (`skill:eval-diagnose`
   proposes one per cluster) and pass `--slice` to `run_baseline.py` and
   `flip_table.py`, so the cases are fixed before any verdict exists. With a
   full run of the parent model already stored, `--baseline record` compares
   against it: `flip_table.py --a <full-run> --b <post-edit> --set <set>
   --slice <name>`.
5. **The keep rule.** `eval.py accept --run <a> --run <b>`, or `R decide` in a
   workflow run (`keep-rule.md`).

Every kind of quality edit takes all five, a documentation edit and a
package-skill edit (`class: skill`) included. A `get_context` probe that now
returns the entity is evidence for the diagnosis, not a reason to keep the
edit. Read a package-skill diff before measuring it: a guide that names the
case, quotes its expected number, or encodes one question's shape fails the
expert test in `skill:eval-improve` and is dropped without a run.

**Speed edits** (`#(rollup)`, `#(materialize)`, `#(extract)`, or `#@ persist`
on a view or named query, each approved by the user) are decided on a query
replay by the latency keep rule (`latency-concepts.md`, "The keep rule"), not
by this page. `query-performance.md` has the steps. A speed edit that also
renames a field or changes a doc is two edits; the second takes the steps
above.

**Record every decision.** Each check that decides (kept, dropped or
undecided) is appended to `<set>/attempts.jsonl`: the edit (`--what`,
`--patch`), the issue (`--issue`), the cases it aimed at, the rule it failed
and a one-line `--lesson`. The improve step reads that file. Write the
`acceptance_check` event (decision, class, baseline and final run ids,
regressions, holdout delta, reason) before any commit, so a dropped direction
leaves a record. Name the lost questions, and any explanation, in the
checkpoint commit message.

On a drop: revert the files (`git restore`) and reload. On keep:
`issue_status: fixed` for what the edit closed, then checkpoint.
