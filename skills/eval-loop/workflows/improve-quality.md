# Improve quality

Read `concepts.md` first.

**One command.** `python3 eval.py optimize --set <set> --budget-usd <N>`
runs this whole workflow with nobody watching: the baseline, the judge
check, diagnose, each candidate with its reruns and repairs, the confirm
check, `R end`, `R push`, and the history app when `--package` names one.
It calls the conductor agent only for judgement: which targets and what
edit, and the written explanation the keep rule sometimes asks for. It
stops trying candidates by the loop's stop rules (`optimize.py` lists them),
and stops the run early only when the budget would run out or on a safety
breach: a held-out golden read before a decision, or another conductor holding
the lock. The rest
of this file is what it does, for running it step by step.

**Read the run through `R show`.** It prints each check's scores for each
group, each working question's verdicts, the failure clusters, each
candidate, and what the keep rule is waiting for. It never prints a holdout
answer or a golden. Never open a run's folder (`events.jsonl`, `artifacts/`),
the set's `held-out/` folder, or the stored golden or answer rows: a read of
one before a decision voids the run. Build the history app with `R
publish-recording`, after `R end`, never by copying rows yourself.

**One conductor at a time.** `R begin` locks the run's out folder, the eval
repo and the skills worktree, and `R end` unlocks them. Another conductor
is refused, with the name of the one holding the lock. Set `R_HOLDER` to
your agent's name when several agents share one session. A lock with no R
command for two hours is stale, and the next `R begin` takes it over. To
clear one held by a conductor that is gone: `R unlock --force`.

**Goal:** one pull request with every model edit `R decide` kept, or a record
of the candidates and what became of each: usually up to 3 (`R candidate
--max-tries N --why "..."` goes past, with the reason stored). Candidates are screened on
`focus` and the kept edits confirmed on every question (`concepts.md`,
"Selection").

1. **Baseline.** `R begin --task improve-quality --target <target>`. On a
   laptop it refuses unless the model server watches the target, since each
   candidate is an edit the server must reload
   (`../reference/optimizing-locally.md`); its Fix line says how. Then a
   check of every question of the published model: `R measure`, `R measure`,
   `R check` (no `--select`: a baseline is `all`). `R measure` answers any
   voided answer again itself before the check. If the check is still
   INVALID only because answers were voided (`unscored`, `run_failed` or
   `voided`), run `R check --recover`: it answers just those again, once each, and checks
   the same runs again (`../reference/measurement.md`, "Voided answers").
   Otherwise, or if it is still INVALID, the harness failed and the number
   measures nothing: find the
   cause and clear it ("When something is stuck" in `concepts.md`), then
   measure again. If it is INVALID a second time, usually stop: `R end
   --status stopped --reason check_invalid`, rebuild the history app (step
   6), and report the test that failed. Go on only when you know the cause
   and have fixed it. Flips do not stop you: they are often what
   the loop is for. A doubted golden does not stop you either: start the
   repair agent for it (`../reference/repair-agent.md`; with an agent set,
   `R decide` starts it itself) and carry on; the keep rule
   holds that question aside until it is repaired. Then `R judge-check`: it
   judges every answer of run b 3 times. `R candidate` refuses while more
   than 10% of the answers got mixed verdicts; it names them. Usually start
   the repair agent for each to fix its rubric, then `R judge-check
   --again`. When that cannot get under the limit (repairs run out on a
   large set), `R candidate --why "..."` goes ahead and leaves the mixed
   questions out of its targets. Under the limit, a question it names is
   usually not a target until its rubric is fixed: start the repair agent
   for it, and carry on. To target it anyway, `--target-ok <qid> --why
   "..."`.
2. **Loop** until 3 candidates are tried (or the number you chose), every
   question passed both runs of the base's check (nothing is left to fix: a finding on a passing answer
   can never be kept), or diagnose finds no cluster whose owner is `model`
   or `package-skill`:
   1. **Diagnose.** Read the dropped candidates for this target (the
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
      default, so the question has one reading). Take unstable questions
      first: one the base check's two runs disagree on (`R check` lists
      them; the history's `question_stability` source has them over every
      run). Make each one stable before trying a stable failure: usually it
      has two readings, and the fix is a doc that picks the default, or a
      dimension that makes one reading the obvious query. When the model has
      several valid versions and no default, the docs say what each counts,
      and a right answer gives each, labelled, and asks which was meant. The
      question itself is never reworded. Start the repair agent only when
      the golden or rubric may be wrong, such as a rubric that accepts one
      version only (`concepts.md`, "When something is stuck").
      For each target, say why it fails before you change anything, from
      its answers and verdicts, and fix that cause. Rerunning only measures
      it again.
      - **The judge is inconsistent**: the same answer got different
        verdicts. The rubric: start the repair agent.
      - **The answerer flips between readings**: some tries take one
        reading, some another. Make the model state the default, or say
        what each version counts.
      - **An ambiguous question meets a rigid rubric**: the answer gave each
        reading, labelled, and the rubric accepts one. Widen the rubric to
        accept the labelled reading.
      - **Consistently wrong**: every try fails the same way. Fix the model.
      An unstable question whose diagnosed owner is `agent-skill` is usually
      not yours to fix: the answering agent's shared skill is at fault, and a
      model edit rarely settles it. Do not start the repair agent for it.
      Target it only if you can say how the model misled the agent, and put
      that in `--what`. Otherwise list it in your reply with diagnose's
      evidence and its confidence.
      Then the stable failures, the largest cluster first. Never repeat a
      dropped candidate unless you can say what is different (with
      `improve.py`, `--repeat-ok <issue> --why "<what differs>"`). Diagnose's owner decides, not the flip's class: a
      flip classed `answerer_slip` is still the model's to fix when diagnose
      finds that a doc line would have prevented the wrong query (for
      example, a source doc that never says the source misses some rows).
      Name the dev questions the candidate targets, one or more, usually not
      a question held for repair: `R candidate` leaves out one the judge
      doubted in the baseline check, with a warning, unless `--target-ok
      <qid> --why "..."` keeps it. The keep rule still does not count it as
      fixed. With fewer
      than 3, `focus` falls back to `all` (`few_targets`). Each target needs
      3 tries on each side, 5 with a single target, and a check gives 2, so
      expect `R decide` to answer **more runs needed** and rerun the targets.
   2. **Open the candidate:** `R candidate --targets <qids> --title "..."
      --what "..."`. It runs Propose's checks (eval-loop's
      `scripts/boxes/propose_rules.py`): a target in no open finding owned by
      `model` or `package-skill` is left out unless `--target-ok <qid> --why
      "..."` keeps it; an edit that states a golden, or repeats a dropped edit,
      needs `--why` (a held-out golden never passes); a read of a sealed golden
      voids it. It checks the edit as it stands, so `R decide` runs the leak
      and repeat checks again on the finished edit.
   3. **Edit,** in an editable copy of the target, starting from the base:
      the published model plus every edit kept in this workflow run. Undo an
      edit that was not kept before the next one. Make the smallest edit that
      fixes the targeted failures. Before you write anything about the data
      into the model, check it with a query on the model server (your host's
      setup says how; on a laptop, `../reference/optimizing-locally.md`).
      Never write a specific answer into the model (a number, a list of
      names); describe how to compute it.
      The `eval-improve` skill has the craft. Reload the copy and check the
      served model changed. A reload makes the server build its retrieval
      index again. `R measure` waits for that, up to ten minutes, and
      refuses if the index is still building or failed.
   4. **Measure the candidate:** `R measure --select focus`, `R measure`,
      `R check`. You decide what it answers. `focus` is its targets and a
      guard of questions that passed the baseline, a fraction of the set.
      Choose `all` (no `--select`) when you want every dev question's answer
      now, for example an edit to a default most questions read. When `R`
      prints that `focus` fell back to every question, note the reason for
      your reply.
   5. **Decide:** `R decide` (`../reference/keep-rule.md`). When it refuses to keep the
      edit until you explain it, read a sample of the lost questions'
      answers, then `R decide --explain "<what changed in behaviour, and why
      the gains outweigh the losses>"`, or `R reject --reason trade`. A golden
      or a dropped edit that only the finished edit holds needs `R decide
      --why "..."`, as at step 2. When
      candidates tried the same targets, prefer the best net, all else
      equal. It answers kept, dropped or undecided, with a reason:
      - **kept**: the next candidate builds on it. Back to 1.
      - **dropped**: write in its note what the next
        attempt should know. Back to 1.
      - **undecided, more runs needed**: when `R` can serve each model itself
        (`../reference/keep-rule.md`, "When it cannot decide yet"), `R
        decide` runs the reruns and decides, and you never see this answer.
        Otherwise run `R measure --rerun` as many times as it
        says. Before each, serve the model it prints: the candidate, or the
        base (your host's setup says how, while the candidate is open). After
        a kept candidate screened on `focus`, the base for the keep rule is
        the published model, without any edit of this workflow run. Then
        `R decide` again.
      - **undecided** for any other reason (with its reason: a doubted golden that decides it, too few tries after the
        last round, reruns nobody could serve): say so in its note. Back to
        1. It is not a reason to avoid that edit later.

      A dropped or undecided candidate can be decided again when the keep rule changed
      or a golden it read was repaired after the decision: `R candidate
      --reopen <candidate> --why "..."`, then serve its edit and `R decide`.
      It reuses the candidate's runs and reruns only the missing tries
      (`../reference/keep-rule.md`, "Reopening a decided candidate").

      When it says a question is **held for repair**, the judge doubted its
      golden, before this edit or only with it, and the decision did not hinge
      on it. With an agent set, `R decide` has already started the repair
      agent and stored what it settled; then reopen the candidate if it
      says so. Otherwise start the repair agent for it
      (`../reference/repair-agent.md`) if no one has. A held question is not a reason
      to stop. When it leaves the candidate **undecided** with the reason
      `doubted_key`, the decision hinges on a doubted golden: repair the golden,
      then reopen and decide it.

      When it **refuses because an agent read a held-out golden**, the run is
      void. Only a read made before a decision counts: one made after the
      last `R decide` (or `R end`) informed nothing that was decided. `R` has marked every candidate of it undecided with the reason `golden_read`, and nothing
      more can be decided in this session: the read stays in your
      transcript, so every later audit finds it again. Stop the loop and
      skip steps 3 and 4. Run `R end`. It audits again, ends the step as
      stopped with the reason `golden_read`, and refuses: that is expected.
      Report the agent and the call the audit named (`R` printed them, and
      `<out>/audit/<workflow>.json` holds them with no golden text). Then start
      the run again from a fresh agent session that has never read a
      held-out golden (`concepts.md`, "Who reads which golden"). Never point the audit at
      another transcript to get past it.
3. **Confirm check.** If a candidate was kept and any candidate was screened
   on `focus` (its check answered only its focus questions; one whose check
   fell back to `all` was not), serve the editable copy with every kept edit and measure every
   question: `R measure`, `R measure`, `R check`, `R decide`. `R decide`
   applies the keep rule's guards on every question against the baseline
   check: net above 0, and the holdout does not drop. A failure rejects every
   kept candidate: say so, and there is no pull request. An INVALID confirm check decides nothing: measure it again,
   or stop and report it. Skip this step when no candidate was screened on
   `focus`: each kept candidate's own check already answered every question.
   A candidate opened after the confirm check started is allowed, with a
   warning: the confirm check runs again once it is decided.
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
   candidate as "stopped before it was decided", with that reason. Then
   load the rows: `R push` (`R flush` where your host's setup loads once a
   turn). You run it, for the repair agent's rows too.
   If it is refused, say so in your reply with the error: the rows stay in
   `<out>`, and a person loads them.
6. **The history app:** `R publish-recording --package <copy>` builds it
   in a subprocess, and only after `R end`. "Rebuild the app" in
   `build-history-app.md` says whether this run needs one: with local storage the app is rebuilt
   once and new rows show without it, and with merged tables an unchanged
   `// Tables read:` line needs none. When it does, rebuild it in its own
   pull request (none for a local copy), and never merge it. Rebuild it even when the run
   stopped early or kept nothing. When there is a model pull request, rebuild
   after `R pr` so the app shows it; on a host with one pull request per
   package, the app's is a second one.

The number for people is the test split of the confirm check, or, with no
confirm check, of the last kept candidate's check: no decision looked at it.
A set with only dev questions has no such number. Report the dev split of
that same check, labelled as dev, and say in one sentence that every keep
decision read those questions, so it overstates how the edit does on
questions nobody tuned against. Name adding holdout and test questions as
the next step for the set's owner.

**Reply:** first, this run's page in the history app. Then each candidate:
what it targeted and why, what it answered (`focus`, `all`, or `focus` that
fell back, with the reason), its gained, lost and net, and kept (with your
explanation, when one was asked for), dropped (with the failed rules) or
undecided (with its reason); the confirm check; and the pull request, or the kept edits
left in the editable copy for a person to publish.
