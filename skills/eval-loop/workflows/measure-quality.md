# Measure quality

Read `concepts.md` first.

**Goal:** a VALID check of the target's quality, per split.

Before step 1, your host's setup has pulled the set into `<set>` with its
`eval.toml` (`pull_set.py`), and `R` defined. After `sample-logs`, pull it
again: the new questions are in this run's rows.

**Were the goldens written in this session?** If this session wrote, imported
or derived the set's keys (`eval-import`, `sample-logs`, `derive_keys.py`),
or you cannot tell, say so in the reply: measuring is fine, but an
`improve-quality` run on this set must start in a fresh session, because
its conductor must never have seen a holdout or test golden ("Who reads which
golden" in `concepts.md`).

1. Unless the instruction says to use the set as it is, run `sample-logs`
   first, inside this workflow run. It adds the questions people asked since
   the last sample.
2. `R begin --task measure-quality --target <target>` (or, after
   `sample-logs`, inside the same workflow run).
3. `R measure`, then `R measure` again: run a and run b. Each takes most of a
   turn. When one exits 3, it continues next turn: run the same command again.
   `R measure` first checks what the model server serves, and refuses a
   server that also serves another package with models, a target model that
   names a stored table, or a draft that is not the published version (its
   Fix line says what to do). If a check cannot be finished, `R check
   --abandon` drops it and the next `R measure` starts a new one.
4. `R check`. It classifies the flips and tests validity. Then `R
   judge-check`: once per set version it judges every answer of run b
   three more times and stores how often a verdict the judge was sure of
   changed (`judge_check`); for a set version it has already checked, it says
   so and does nothing. Each run already judges an answer again when the
   judge was unsure or the verdict changed since the previous run; this
   checks the verdicts it was sure of.
5. **Decide whether the number stands.** INVALID: find the cause and clear
   what you can ("When something is stuck" in `concepts.md`), then measure
   again once. Still INVALID: say which test failed and who fixes it (the
   flip table in `concepts.md`). A doubted golden: start the repair agent
   (`../reference/repair-agent.md`), and once it has repaired the golden, measure again. Do not report an INVALID
   check as the target's quality. Many flips do not make a check INVALID:
   report their share and its range. `model_ambiguous` flips are model gaps
   worth naming; list them by question id.
6. `R end`.
7. **The history app:** "Rebuild the app" in `build-history-app.md`
   says whether this run needs one: with local storage the app is rebuilt
   once and new rows show without it, and with merged tables an unchanged
   `// Tables read:` line needs none. When it does, rebuild it in its own
   pull request (none for a local copy), and never merge it.

**Reply:** first, this run's page in the history app. Then what search
found, before any pass rate: run `retrieval_points -> in_run` with
`+ { where: workflow_run_id = '<W>' }` when you rebuild the app, take run b,
and say it as the app does: "Search found everything the answer needed for
`found` of `checked` questions. Of those, `found_right` were answered
right." Then how many of the rest were wrong (`missed_wrong`, a gap the
model owner can fix) or neither right nor wrong (`missed_neither`), and how
many could not be checked (`not_checkable`). A near match and an unsure
answer count in the search totals like any other.
These are counts only. Then the
recently-asked headline of this check (its row of `recently_asked ->
by_check`, run when you rebuild the app; `concepts.md`, "Recently asked"),
or, with no asks in its window, say the number is the test split. Then
passed of scored per split from the check with the 95% ranges, VALID or the
test that failed, the questions with no verdict and why, and the flips by
class.
