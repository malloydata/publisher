# Measure quality

Read `concepts.md` first.

**Goal:** a VALID check of the target's quality, per group.

Before step 1, your host's setup has pulled the set into `<set>` with its
`eval.toml` (`pull_set.py`) and defined `R`. After `sample-logs`, pull it
again.

If this session wrote, imported or derived the set's goldens (`eval-import`,
`sample-logs`, `derive_keys.py`), or you cannot tell, say so in the reply:
an `improve-quality` run on this set must start in a fresh session
(`concepts.md`, "Who reads which golden").

1. Unless told to use the set as it is, run `sample-logs` first, inside this
   workflow run.
2. `R begin --task measure-quality --target <target>` (or, after
   `sample-logs`, inside the same workflow run). From here the golden audit
   reads your own tool calls, free, before every step that costs money: a
   shell command that names a place a held-out golden is kept voids the run,
   so write notes with a file tool (`concepts.md`, "The golden audit").
3. `R measure`, then `R measure` again: run a and run b. When one exits 3, run
   the same command again next turn. `R measure` refuses a server that also
   serves another package with models, a target model that names a stored
   table, or a draft that is not the published version; its Fix line says
   what to do. `R check --abandon` drops a check that cannot be finished.
   Before run a, `R measure` makes sure each scored golden with a value has a
   route on the served model: it runs an earlier version's routes first, free,
   and has the golden agent write the ones still missing, in one paid call
   (`../reference/roles.md`, "Golden agent"). It prints how many have none, and
   how many goldens a route disagreed with: those need review and are not
   scored. The routes are lines in the set's files: commit them with the set.
   A golden that takes a definition from the model here is scored once an
   agent that did not write it confirms its value, one more paid call for
   each. A golden still `provisional` is not scored: the one command that
   verifies it is `verify_goldens.py --set <set> --promote` (eval-import
   `reference/deriving-a-golden.md`). `R check` says what the scored goldens
   rest on: repeat that line with the number.
4. `R check` (classifies flips, tests validity: `concepts.md`, "When a
   quality number counts"). Then `R judge-check`, once per set version and
   judge (`../reference/checking-the-judge.md`).
   To say why answers were wrong, diagnose the check (paid; it prints its
   cost first), with each run named as `R check` prints it: `R exec -- EVAL
   diagnose --set <set> --run <run a> --compare-run <run b> --both-arms`.
   `R show` then prints each cause.
5. **Decide whether the number stands.** INVALID: clear what you can
   (`concepts.md`, "When something is stuck") and measure again once. Still
   INVALID: say which test failed and who fixes it. A doubted golden: start
   the repair agent (`../reference/repair-agent.md`), then measure again
   once it is repaired. Never report an INVALID check as the target's
   quality. Flips do not make a check INVALID: report their share and range,
   and list `model_ambiguous` flips by question id.
6. `R end`.
7. **The history app:** `build-history-app.md`, "Rebuild the app".

**Reply:** this run's page in the history app. Then what search found,
before any pass rate: run `retrieval_points -> in_run` with `+ { where:
workflow_run_id = '<W>' }` when you rebuild the app, take run b, and say "Search
found everything the answer needed for `found` of `checked` questions. Of
those, `found_right` were answered right", then `missed_wrong`,
`missed_neither` and `not_checkable`, as counts. Then the recently asked
headline (its row of `recently_asked -> by_check`; `concepts.md`, "Recently
asked"), or the test group when the window has no asks. Then passed of
scored per group with 95% ranges, VALID or the failed test, the questions
with no verdict and why, and the flips by class. Name each question the run
says is not scored, and when it says the set is too easy, say that too.
