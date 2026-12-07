# Improve quality

Read `concepts.md` first.

**Goal:** one pull request with every model edit `R decide` kept, or a record
of up to 3 candidates and what became of each. Candidates are screened on
`focus` and the kept edits confirmed on every question (`concepts.md`,
"Selection").

1. **Baseline.** `R begin --task improve-quality --target <target>`. On a
   laptop it refuses unless the model server watches the target, since each
   candidate is an edit the server must reload
   (`../reference/optimizing-locally.md`); its Fix line says how. Then a
   check of every question of the published model: `R measure`, `R measure`,
   `R check` (no `--select`: a baseline is `all`). If it is
   INVALID, the harness failed and the number measures nothing: find the
   cause and clear it ("When something is stuck" in `concepts.md`), then
   measure again. If it is INVALID a second time, stop: `R end --status
   stopped --reason check_invalid`, rebuild the history app (step 6), and
   report the test that failed. Flips do not stop you: they are often what
   the loop is for. A doubted key does not stop you either: start the
   repair agent for it (`../reference/repair-agent.md`) and carry on; the keep rule
   holds that question aside until it is repaired.
2. **Loop** until 3 candidates are tried, or diagnose finds no cluster whose
   owner is `model` or `package-skill`:
   1. **Diagnose.** Read the rejected candidates for this target (the
      history's `rejected_candidates` view and `<out>/notes/`). Then run
      `R exec -- EVAL diagnose --set <set> --run <base run a> --compare-run
      <base run b> --both-arms`, where the base runs are the two runs of the
      base's check (`R check` printed them). When the base is a candidate
      screened on `focus`, its check answered only its focus questions:
      diagnose the baseline check's runs instead, and do not target a
      question an earlier kept candidate targeted. It diagnoses the dev
      failures of both runs, and the questions that were near_match in both.
      Read its clusters with the check's `model_ambiguous` flips, and the
      `UNDEFINED-TERM` issues it prints: each names a term the answers relied
      on that the model does not define. **Choose what to fix:** clusters
      whose owner is `model` or `package-skill`, and `UNDEFINED-TERM` issues
      (define the term: a dimension, a filter, or a doc that names the
      default, so the question has one reading), the largest first, not a repeat of a rejected candidate unless you can say
      what is different. Diagnose's owner decides, not the flip's class: a
      flip classed `answerer_slip` is still the model's to fix when diagnose
      finds that a doc line would have prevented the wrong query (for
      example, a source doc that never says the source misses some rows).
      Name the dev questions the candidate targets, one or more, never a
      question held for repair: `R candidate` refuses one the judge doubted
      in the baseline check. With fewer
      than 3, `focus` falls back to `all` (`few_targets`). With one target,
      two runs on each side cannot pass the keep rule (p = 1/6), so expect
      `R decide` to answer **more runs needed** and rerun that question.
   2. **Open the candidate:** `R candidate --targets <qids> --title "..."
      --what "..."`.
   3. **Edit,** in an editable copy of the target, starting from the base:
      the published model plus every edit kept in this workflow run. Undo an
      edit that was not kept before the next one. Make the smallest edit that
      fixes the targeted failures. Before you write anything about the data
      into the model, check it with a query. Never write a specific answer
      into the model (a number, a list of names); describe how to compute it.
      The `eval-improve` skill has the craft. Reload the copy and check the
      served model changed.
   4. **Measure the candidate:** `R measure --select focus`, `R measure`,
      `R check`. You decide what it answers. `focus` is its targets and a
      guard of questions that passed the baseline, a fraction of the set.
      Choose `all` (no `--select`) when you want every dev question's answer
      now, for example an edit to a default most questions read. When `R`
      prints that `focus` fell back to every question, note the reason for
      your reply.
   5. **Decide:** `R decide`. It answers one of four:
      - **kept**: the next candidate builds on it. Back to 1.
      - **rejected**: write in its note what the next attempt should know.
        Back to 1.
      - **more runs needed**: run `R measure --rerun` as many times as it
        says. Before each, serve the model it prints: the candidate, or the
        base (your host's setup says how, while the candidate is open). After
        a kept candidate screened on `focus`, the base for the keep rule is
        the published model, without any edit of this workflow run. Then
        `R decide` again.
      - **inconclusive**: say so in its note. Back to 1. It is not a reason
        to avoid that edit later.

      When it says a question is **held for repair**, the judge doubted its
      key before this edit too. Start the repair agent for it
      (`../reference/repair-agent.md`) if no one has. A held question is not a reason
      to stop.
3. **Confirm check.** If a candidate was kept and any candidate was screened
   on `focus`, serve the editable copy with every kept edit and measure every
   question: `R measure`, `R measure`, `R check`, `R decide`. `R decide`
   applies the regression rule on every question against the baseline
   check. A regression rejects every kept candidate: say so, and there is no
   pull request. An INVALID confirm check decides nothing: measure it again,
   or stop and report it. Skip this step when no candidate was screened on
   `focus`: each kept candidate's own check already answered every question.
4. **Pull request.** If an edit was kept (and confirmed, after step 3), and
   your host's setup allows a pull request for the target, open one from the
   editable copy with every kept edit: the diff, the targeted questions, and
   passed of scored per split with the 95% ranges, for the baseline check
   and for the confirm check (or, with no confirm check, the last kept
   candidate's check). Never merge it. `R pr --url <url>`. When the host's
   setup says not to open one for the target, leave the kept edits in the
   editable copy, do not run `R pr` (the candidates stay `kept`), and
   report the edits and where they are for a person to publish.
5. `R end`. If you stop before every open candidate is decided (the budget
   or the turn limit ran out), end with why: `R end --status stopped --reason
   budget_reached` or `--reason turn_limit`. The app then shows the open
   candidate as "stopped before it was decided", with that reason.
6. **Rebuild the history app:** "Rebuild the app" in `build-history-app.md`,
   in its own pull request. Never merge it. Rebuild it even when the run
   stopped early or kept nothing. When there is a model pull request, rebuild
   after `R pr` so the app shows it; on a host with one pull request per
   package, the app's is a second one.

The number for people is the test split of the confirm check, or, with no
confirm check, of the last kept candidate's check: no decision looked at it.

**Reply:** first, this run's page in the history app. Then each candidate:
what it targeted and why, what it answered (`focus`, `all`, or `focus` that
fell back, with the reason), and kept, rejected (with the failed rules) or
inconclusive; the confirm check; and the pull request, or the kept edits
left in the editable copy for a person to publish.
