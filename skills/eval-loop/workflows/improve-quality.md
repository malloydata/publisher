# Improve quality

Read `concepts.md` first.

**One command.** `python3 eval.py optimize --set <set> --budget-usd <N>` runs
this whole workflow unattended: the model reading, the baseline, the judge check, diagnose, each
candidate with its reruns and repairs, the confirm check, `R definitions`, `R end`, `R push`,
and the history app when `--package` names one. It calls the conductor agent
only for judgement: which targets and what edit (step 2), and the written
explanation the keep rule sometimes asks for. It stops by the loop's stop
rules, or early when the budget would run out, a held-out golden was read, or
another conductor holds the lock. An edit that is not kept never stays in the
model's files: whichever way its candidate ends (dropped, undecided, the
budget, a refusal, a failed agent, an error, an interrupt), the files go back
to the last kept model and the server serves it. The same holds for edits
kept at search whose answer check does not confirm them, an undecided check
included. The rest of this file is the same workflow step by step.

**The objective** says what the run works for. A person, or the workflow's
inputs, chooses it once, when the run begins: `--objective <name>` on `R
begin` or `eval.py optimize`. You never choose it yourself, and nothing
changes it later: a resume or a take-over keeps it, and naming another one
there is refused. `R show` and `R end` print it.

- `answer_quality` (the default): the run may stop once every working
  question is right on every try, even when an agent found its fields only
  by listing a source.
- `first_search`: right answers alone do not stop the run while the search
  phase is open. It goes on until that phase ends for one of its own reasons
  (step 2, "The order"), or the budget is reached. When every question left
  has a cause no search change can act on (the server's, the agent's or the
  set's to fix), the run stops and names each working question with its cause
  and owner; held-out ones are counted. An edit kept at search still needs
  its answer check, which must lose no answer.

**Read the run through `R show`**: each check's scores per group, each
working question's verdicts, where each question stands over its tries (its
series: `../reference/framework.md`, "What is scored"), the questions set
aside awaiting sign-off, the failure clusters of the base check (once
`R exec -- EVAL diagnose` diagnosed its runs; until then it says how), each
candidate, and what comes next in this file's order, each command whole. It never prints a holdout
answer or a golden.

**How the loop reads a run.** One page holds the rules, and this file only
names them: `../reference/framework.md`.

- The model is read before any paid step (step 1).
- Each try is scored by its outcome and its route: right, right by another
  route, followed the set's policy for an unclear question, or wrong with a
  tag for how. There is no "near match": close is wrong.
- A question whose golden changed during the run is set aside for the rest
  of it and awaits sign-off (`R show` lists it with who signs). A rename the
  model made is the exception: `R repair` applies it and nobody waits.
- Each edit states its kind (step 2.2).
- `R end` closes with the overfit note for each kept edit (step 6).
- No change ends a run open. `R end` stores the diff of a change that is
  still open, records it undecided (`run_ended`: the run ended before it
  was decided), and puts its edit back when the files still hold it.
Never open a run's folder, `held-out/`, or the stored golden or answer rows
(`concepts.md`, "Who reads which golden"). What diagnose wrote is in `R show`:
under each failure cluster that names a working question it prints the cause
and the evidence, so no file of a run needs opening to read them.

**The golden audit, before you begin.** From `R begin` on, a free script
reads your own tool calls. A shell command, a file read or a search that
names one of those places voids the run, even when it opened nothing: a
path in text a shell command writes can count. So write your notes with a
file tool, never with a shell command, and never type the sealed folder's
name in one. It runs before every step that costs money and at `R show`;
a void run says so there, with the one thing to do (`concepts.md`, "The
golden audit").

**One conductor at a time.** `R begin` locks the run's out folder, the eval
repo and the skills worktree; `R end` unlocks them. Set `R_HOLDER` to your
agent's name when several agents share a session. A lock with no R command
for two hours is stale and the next `R begin` takes it. `R unlock --force`
clears one held by a conductor that is gone.

**Goal:** one pull request with every edit `R decide` kept, or a record of
each candidate and what became of it. The stop rules are in `concepts.md`,
"Candidate states". Candidates are screened by the search check or on
`focus`, and confirmed on every question (`concepts.md`, "Selection").

1. **Baseline.** `R begin --task improve-quality --target <target>`. On a
   laptop it refuses unless the model server watches the target
   (`../reference/optimizing-locally.md`). Then read the model: `R exec --
   SCRIPT read_model.py ask --set <set> --record <out>`. It is read once per
   run, on the model the run starts from, before the base check, and not
   again after a kept edit: the next run reads the kept model as its base.
   `R show` says the same. One agent call: $0.31 to $0.48 on the storefront
   model in three paid runs. The script prints what it cost,
   counts it in the run's spend, and keeps the transcript in
   `<out>/model-reader/`; `R show` lists what it found
   (`../reference/roles.md`, "Model reader"). Then check the published model:
   `R measure`, `R measure`, `R check` (no `--select`). The first `R measure`
   has the routes of scored goldens that have none written before anything is
   answered (`measure-quality.md`, step 3): without one, the search check
   reads a question undecided. If the check is
   INVALID only because answers were voided, run `R check --recover`
   (`../reference/measurement.md`, "Voided answers"). If an answer run stops
   after its answers were paid for, `R measure` prints the rebuild that
   records it for free: run that, never `R measure` again first. If the
   session itself ends after a VALID base check and before the first
   candidate, a fresh session keeps that check: `R begin --take-over`
   (`../reference/recording.md`, "The golden audit"). Otherwise find and
   clear the cause (`concepts.md`, "When something is stuck") and measure
   again. Whether to stop after a second INVALID is your judgement (no
   script stops it): when you do not know the cause, `R end --status stopped
   --reason check_invalid`, rebuild the app (step 7) and report the failed
   test.
   Flips and doubted goldens do not stop you. What a doubt means is said by
   `R check`, `R decide` and `R show`, never by a run's own report
   (`../reference/keep-rule.md`, "A golden the judge doubted"). Doubted on
   every try: start the repair agent when `R show` names it
   (`../reference/repair-agent.md`; with an agent set, `R decide` starts
   it) and carry on. Doubted on one try and matched on another: no repair;
   the question counts by its results, and if its tries disagree `R show`
   lists it as unstable with its finding. Then `R judge-check`: about $1, and
   free when an earlier run of this set with the same judge and goldens has
   one (`R show` names it). While `R
   candidate` refuses for mixed verdicts, start the repair agent for each
   named rubric and run `R judge-check --again`, or go ahead with `R
   candidate --why "..."`, which leaves those questions out of its targets
   (`../reference/checking-the-judge.md`). To target one anyway,
   `--target-ok <qid> --why "..."`. Then `R measure --search`: the search
   check of the base, for which no answer run is paid. It sends every call each answerer of the base check
   made, each as it was sent: a search under its own scope, a listing as a
   listing (`../reference/boxes.md`, "The search check").
   The search check and an answer run read one measure, so their numbers
   are the same kind of number (`../reference/framework.md`, "What search
   did for one try"). Each says, per try and in questions, how the agent
   got the fields a right answer reads: by its first search, by a later
   search, only by listing a source, or never. An answer run reads it from
   the calls its own agent made. The search check reads it from those
   calls sent again on the model now served, so it says, with no answer run paid for, what an
   answer run on that model would read if the agent searched the same way.
   After an edit an agent may search in other words, which only an answer
   run shows. An answer the judges called right is also read by the fields
   its own final query read, so a right answer reads "never got it" only
   when that query read a field no call returned. The check waits until
   the server ranks a search, and R refuses to compare a check in which a
   call errored: run it again: no answer run is paid for it.

   The stored tries' later searches and listings were chosen by an agent
   that saw what the server returned on the day of its run. When the
   server searches another way now (a run taken over after its mode
   changed), only each try's first search is like for like, and `R
   measure --search` says so. `R measure --search --probe` makes the
   searches again first: for each question an agent is given the question
   and `get_context` only, searches as an analyst would, and gives no
   answer (`scripts/search_probe.py`). The check then sends the probe's
   tries, and says which tries it sent. The probe is a paid step, one
   small agent call a question, behind the run's budget. It needs no
   answer run, so it also measures search before the base check: `R
   begin`, then `R measure --search --probe`. It is made on the base,
   before the first search change.

   Every search number also says who picked the fields of the answers,
   read from the answers themselves. With a chat model configured on the
   model server (`PUBLISHER_RETRIEVAL_LLM_PROVIDER`, `_MODEL` and
   `_API_KEY`), the model picks, for each source, which of the fields
   search found answer each target. With none, the server serves each
   target's top 3 measures and top 5 dimensions, and a measure ranked fourth
   does not come back at all. The two give different answers to the same
   search, so the sentence ends "fields picked by the server's model" or
   "top hits only (no model picked the fields)", `serve.py` and
   `R measure --search` say so in one line when no model picks, and a
   check measured one way is never compared with a check measured the
   other. An answer where a pick call of the server's model did not
   answer (a dead key, a time-out) has fields served as top hits. It
   is one try measured the other way, not a run measured the other
   way. The run keeps its mode, that try's search is not judged, its
   question is set aside from the comparison with its own reason, and
   the rest is compared. An answer run answers such a question once
   more by itself. R says how many there were after each measurement,
   and refuses a run where they pass 5% of its tries and 2 tries:
   check the model's key, then measure again. Two answers look like
   that one and are not. Where only the model's call that orders the
   sources did not answer, the fields are still the model's picks: the
   try is judged like any other, and R says how many. A search that
   returned no field had nothing to pick from. `serve.py` passes the model's settings to the model server
   whenever they are exported and prints the mode the server ended up
   in (`reference/setting-up-a-set.md`). `R begin` pins the mode,
   and R refuses a measurement on a server in another mode before it
   starts, so no answer run is paid for and then not compared. Measure the way your users' server is configured. The number says how much work
   search saved the agent. It is not a count of right answers.

2. **Loop** until the stop rules end it (`concepts.md`, "Candidate states"),
   every working question is right on every try of the newest check of the
   current model (an unstable one is not right; with the objective
   `first_search`, only once the search phase has ended too:
   `right_answers_next` in `scripts/boxes/loop_rules.py`), or no finding owned by
   `model` or `package-skill` is open.

   **The order.** `R show` names the phase and what comes next.
   1. Search: it goes on while a working question is not found by the
      first search. The work is every working question that has a route
      and whose worst search outcome over its stored tries is not "found by
      the first search", on the newest search check of the model as it
      stands (`not_found_first` in `scripts/boxes/loop_rules.py`). `R show`
      lists each with its search outcome, the cause Diagnose named for each
      field its first search lacked, with the row of the server's trace
      that shows it, and its state: aimed at by a change not decided yet;
      left, when no cause of it is one a search change can act on (the
      server's, or a fix the stored searches cannot show) or the phase was
      ended with a written reason; or open. Once the change that aimed at
      it is decided, kept or dropped, a question still not found is open
      again: a kept change that helped another question did not settle it. The causes are one list
      (`SEARCH_CAUSES` in `scripts/boxes/diagnose_rules.py`; eval-diagnose,
      "The cause of a search miss"), and each has one generic fix and kind
      of edit (eval-improve, "The fix for each cause of a search miss").
      `R show` names the next cause to aim at and its questions, as one
      whole command. A question that needed a listing is the plainest sign
      of a search failure worth fixing: the agent read a source's whole
      field list because no search returned the field, and that does not
      scale to a large package. Each change is checked by `R measure
      --search`: kept when a question's search outcome got better and no
      question's got worse, whether or not the questions it aimed at
      changed: if it helps, it is kept. A try's search outcome is how it
      got its fields, from best to worst: the first search, a later search,
      a listing, never. When none of its aimed questions got better, the
      decision says so and it stays kept. A published
      source built on another published source is just another way to
      answer when the same query gives the golden's value there: a field
      found on it is found. When it gives another value, the field is a
      hazard and has its own cause. When it finds no rows there, that source
      holds nothing for the question: no hazard, no finding. A query the
      server could not be asked there is "not judged", never a miss. No
      copy changes a golden's status or stops a run. Before telling a
      person that a model disagrees with itself, read the copy's note:
      both values and both sources' filters. Two filters that ask
      different things are two questions, not a disagreement. A question whose change was
      dropped stays open, and may be tried again in another way with no
      `--why`. The phase ends when the first search finds every working
      question that has a route, or when it is stalled: two changes in a
      row gave no question a better search outcome, or every question left
      is in the state left. `R show` then says so, with what is left by
      cause. It does not end at the bar. Until then, leaving it (an answer
      candidate, or the answer check of the kept edits) is refused while a
      question is open; `--why "<reason>"` ends it early, stored, and the
      questions still open are then left with that reason. A `define` edit
      is an answer candidate by its kind.
      Any other kind is a search candidate while the phase is open, unless
      `--skip-search "<why>"` says search cannot see it (it changes only a
      guide or a convention). The count of questions the first search
      found is a headline beside the count of right answers: `R show` and
      `R end` say both, at the start of the run and now.
   2. Answer: diagnose once, then the edits that need an answer run (a
      missing definition, a convention, the agent's skills), stacked on the
      edits kept at search. An edit that changed the model's fields still
      gets a search check first (step 2.4). No paid check of the search edits comes first:
      the candidate's answer check covers them. They stay kept when it loses
      no question; the candidate is judged by the keep rule against the base
      check. When it loses a question, every edit it measured is dropped,
      and `R decide` says how to confirm them again in parts. With no answer
      edit wanted, the search edits get their answer check alone (step 3).
      Still wrong after it: one more round, a diagnose and a candidate.

   An unattended conductor started by `optimize.py` does only the judgement
   in steps 2.1 and 2.3: it reads `R show`, chooses targets, writes the edit
   and replies with its prompt's JSON (not eval-improve's report, and no
   ledger events). In the search phase its request names the questions to
   aim at, by cause (`aim`), and the script goes on until the first search
   finds every question, the phase is stalled, or the budget is reached. Lines marked (person-run) are commands the script runs for it.

   1. **Diagnose and choose.**
      - (person-run) Read the dropped candidates for this target (the
        history's `rejected_candidates` view and `<out>/notes/`). The search
        phase reads only the findings `R measure --search` wrote.
        Once in the answer phase (phase 2 above), run the one paid diagnose
        command `R show` prints for the newest valid check of the base
        model, with its estimate. It covers every working question not right
        on every try of that check (wrong or unstable), less those an
        edit kept at search aimed at, and writes a finding `R candidate`
        accepts for each. It stays good until an edit is kept. A narrower
        call (`--only <qid>`) adds the finding for its question.
      - Route by cause, by phase (above). A field no search asked for,
        with nothing served that it goes with (the agent's or the set's to
        fix), a fix the stored searches cannot show, or a wrong answer
        built from every field it needed, waits for the answer phase.
      - Choose from clusters owned by `model` or `package-skill`, and from
        `UNDEFINED-TERM` issues (define the term: a dimension, a filter, or a
        doc that names the default). Diagnose's owner decides, not the flip's
        class.
      - **Batch by default.** In a first round, put the fix for every
        failing question you can name a cause for into one candidate, a
        target per question, so one answer check covers them all. Each fix
        is still the smallest edit for its cause (`eval-improve`). When `R
        decide` drops a batched candidate, it says which targets it fixed
        and which question it lost: split it, keeping the fixes for the
        targets it fixed.
      - Work unstable questions like any other failure, and first. `R show`
        lists each with its tries and its finding, which names the flaky half
        (eval-diagnose, "A question unstable across tries"). The answer is
        flaky: an edit (eval-improve says which). The judge is flaky (the
        tries gave the same answer, and judges that were not sure, or
        votes that split, did not judge them alike): no model
        edit. Repair the golden, through the repair agent, so its rubric
        says what counts; a person signs the repair off. `R show` names
        that step. Two tries that lead with the same figure and were each
        judged with no doubt, one right and one wrong, are not the judge's
        half: `R show` says the script cannot tell, and the fix is the
        diagnosis. A try the judges left for a person is a try, neither
        right nor wrong: beside a right try the question is right on some
        tries, on every line that counts it.
        An ambiguous question's golden expects each reading, labelled, or a
        caveat that says it is ambiguous; widen a rigid one the same way.
        Never reword the question.
      - Which question may be a target, the one rule. It is in an open
        finding that `model` or `package-skill` owns as the root cause (a
        `contributing` or `unfalsified` cluster is not one), or it is
        unstable and the answer is the flaky half, which is a finding of
        its own. `R candidate` leaves out any other, such as one only
        `agent-skill` or `retrieval` owns or one whose judge is the flaky
        half, unless `--target-ok <qid> --why "<what a model doc would
        change for the agent>"`. It prints which rule kept each target.
        Report a question you leave out with diagnose's evidence.
      - Stable failures, largest cluster first. Never repeat a dropped
        candidate unless you can say what differs (with `improve.py`,
        `--repeat-ok <issue> --why "<what differs>"`). A question a kept
        edit targeted may be targeted again while it is still wrong; `R
        candidate` leaves out one the base now gets right, unless
        `--target-ok <qid> --why "..."`.
      - Name the working questions it targets. `R candidate` leaves out a
        question the judge doubted, unless `--target-ok <qid> --why "..."`.
        Tries needed per target: `../reference/keep-rule.md`; a check gives
        2, so expect "more runs needed".
   2. (person-run) **Open the candidate:** `R candidate --targets <qids>
      --title "..." --what "..." --edit-kind <describe|structure|define|
      curate|index>`. The kinds, and what each needs, are in
      `../reference/framework.md`, "The kinds of edit"; `eval-improve`, "State
      the kind of your edit", says how to follow them. A `define` edit also
      names who or what says the business means it (`--attested-by "<a
      convention id of the set, or the person or document>"`): with none it
      asks for `--why`, and the edit is stored flagged (an unattended run
      takes only the id of a convention about that term, and holds any edit
      that adds a field for a term nobody defines, by the golden or the
      diagnosis, to the same); `R show`, `R end` and
      the change's page name it for a person to confirm. It runs Propose's
      checks (`scripts/boxes/propose_rules.py`); a refusal names its fix
      (`--target-ok`, `--why`).
   3. **Edit,** in an editable copy, starting from the base (the published
      model plus every edit kept in this run; undo an edit that was not
      kept). Follow the `eval-improve` skill: the smallest edit that fixes
      the targeted failures, every claim about the data checked by a query
      on the model server, no answer written into the model. Reload the copy
      and check the served model changed. You make the edit; `R measure` and
      `R decide` then check it by its kind and change nothing (a `curate`
      edit: the package compiles, the queries people ran, `<set>/
      workload.jsonl` or `--workload <file>`, still compile, every report
      still loads its tiles, and what a data app queries is still
      queryable). `R measure` waits for the
      retrieval index to be ready and refuses when it stops making progress
      (`../reference/pinning-a-run.md`).
   4. (person-run) **Measure:** in the search phase, `R measure --search`
      (no answer run is paid for it). Dropped: undo the edit and go back to 2.1; no answer run starts.
      Kept: commit it, then back to 2.1, until the phase ends; then the
      answer phase. In the answer
      phase: `R measure --select focus`, `R measure`, `R check`; use
      `all` (no `--select`) when you want every working answer now, for
      example an edit to a default most questions read. Note any fallback
      reason for your reply.
      Before an edit is scored, `R measure` runs each golden's routes on it.
      When the edit changed the model's fields, it also has the golden agent
      write again the routes of the questions the edit aims at, and keeps a
      route only when it gives the golden's value: one agent call, about
      $0.25 (an estimate, inside the budget), which `R measure` prints. A question
      whose routes were not written reads "not checked", and `R show` gives
      the command that asks again. No golden changes, so no question is set
      aside. The routes are lines appended to the set's `routes.jsonl`
      (one per question and model version): commit them with the edit they
      were written for (`git add` the set; a held-out question's routes go to
      the sealed folder, whose text git is told never to print, so `git
      diff` says only that the file differs). To undo a dropped edit,
      `git restore` the model files you edited, by name; to keep one, save
      nothing, since `R` stored its diff when it was dropped. Never ask git
      for the sealed folder's text (`--text`, or the file by name): the golden
      audit counts it as a read.
      Then, free and before any answer is paid for, `R measure` sends that
      edit the searches each stored try of the base sent, each try on its
      own, and reads whether they return every field of a route written for
      it. A field that does not come back still counts when a description
      that did come back names it: the answerer reads the name. A field the
      model already had, which the same searches did not return before the
      edit either, is not held against the edit: that answerer found it
      another way, and `R measure` names it and goes on. When a field
      is neither returned nor named for some try, `R measure` stops and names
      the field, the question and that try's searches: an answerer that
      searches the same way would never see the
      new field. Make those words reach it (the field's `#(doc)`, an
      `#(index)`, or the package's search guide), save and run `R measure`
      again (the watching server recompiles a saved file; do not reload it
      as well); or go past it with `--why`, which is stored. The script decides
      whether this check runs, from the edit's kind and whether the model's
      fields changed, and prints why when it does not. No flag skips it. `R
      measure --search` on an open answer candidate runs the same check by
      hand and decides nothing. No answer run is paid for the searches. The routes
      step before them is paid for, the first time an edit that changed the model's
      fields is served: the golden agent writes the aimed questions' routes
      again (about $0.25), once, and `R measure` then reuses them.
   5. (person-run) **Decide:** `R decide` (`../reference/keep-rule.md`).
      - When it asks for an explanation: read what diagnose wrote about the
        lost questions and their verdicts in `R show` (never a run's answer
        files: the golden audit counts them), then `R decide --explain "<what changed, and why
        the gains outweigh the losses>"` (for a ton of movement, naming each lost question by its
        id), or `R reject --reason trade`. A
        golden or dropped edit only the finished edit holds needs `R decide
        --why "..."`.
      - **kept**: commit the model's files now (SKILL.md, "Checkpoint");
        the next candidate builds on it. **dropped**: write what
        the next attempt should know in its note. Back to 2.1.
      - **undecided, more runs needed**: when `R` can serve each model it
        runs the reruns itself; otherwise serve the model it prints and run
        `R measure --rerun` as often as it says, then `R decide` again.
      - **undecided** for another reason: say so in its note; back to 2.1.
      - Reopen a decided candidate after the keep rule changed or a golden
        it read was repaired: `R candidate --reopen <candidate> --why
        "..."`, serve its edit, `R decide`.
      - **held for repair** (a golden doubted on every try): start the
        repair agent if `R decide` did not; carry on. A golden doubted on
        one try and matched on another is not held (step 1). Undecided
        with `doubted_golden`: repair, then reopen. A
        repaired question is set aside for the rest of the run and awaits
        sign-off (`../reference/repair-agent.md`, "Who signs a repair").
      - **refused because the run is void** (the golden audit found a call
        that names a place a held-out golden is kept; any command may say
        so, and `R show` leads with it): stop the loop, skip steps 3 to 5,
        run `R end` (it refuses, as expected), report the call it named
        (`<out>/audit/<workflow>.json`), and start again from a fresh
        session. There, a run that stopped before its first candidate keeps
        its paid base check: `R begin --take-over`
        (`../reference/recording.md`, "The golden audit").

3. **Confirm check.** Kept edits that no check of every question measured
   yet (kept at search, or on `focus`) and no answer-phase candidate will
   cover: serve the copy with every kept edit and run `R measure`, `R
   measure`, `R check`, `R decide` (its rule: `concepts.md`, "Confirm
   check"). While a question the first search did not find is still open,
   the first `R measure` here is refused unless `--why "<why the search
   phase ends now>"`; the reason is stored with the kept edit. A drop drops every kept candidate
   and there is no pull request. When it dropped several, `R decide` says how
   to confirm them again in parts, each part its own confirm check. An INVALID
   confirm check decides nothing: measure again or stop and report. An
   undecided one confirms nothing either: `R decide` says what evidence is
   missing and reruns the held-out questions it is short of itself. Report
   edits it left undecided as not confirmed, with no pull request.

4. **New definitions.** `R definitions`, after the last decision. One agent
   call proposes a definition for each term nobody has defined, or a
   question for a person; no measured number includes them. Each is a commit
   on the branch it names, on top of the kept edits, and the model's files
   stay as they are. A definition whose text states an answer is left out. After
   a kill, `R definitions`, `R begin` and `R end` first put the kept model
   back, or refuse and say why.

5. **Pull request.** If an edit was kept (and confirmed), or a definition
   proposed, and your host's setup allows it, open one with the text of
   `<out>/pull-request.md`: from the branch `R definitions` names, else from
   the copy. Never merge it. `R pr --url <url>`. Where no pull request is
   allowed, leave the edits in the copy, skip `R pr`, and report where they
   are; after `R end`, add each proposed definition to the draft, list them
   apart from the measured edits, and do not publish. A person publishing
   the draft approves them.

6. `R end`. It says where the model stands, the questions awaiting
   sign-off, each edit flagged for a person, and the overfit note for each
   kept edit. A define or structure edit is checked: a sibling question
   shares a `patterns` name with a target, sits in another family, and rests
   on what the edit changed, which is a field it added or a convention of
   the set the edit itself attests (`--attested-by`) and one of its targets
   rests on (`edit_touched` and `rests_on_edit` in
   `scripts/boxes/compare_rules.py`). A convention its targets rest on that
   the edit does not attest is not counted. The note says what the siblings asked
   at the final check showed, or "not checked for overfit" with none. A
   describe, index or curate edit gets no overfit check, and the note says
   so. A note, never a rule; it is stored with the edit, so the app says the
   same. Stopping before every candidate is decided: `R end --status
   stopped --reason budget_reached` or `--reason turn_limit`. Then `R push`
   (`R flush` where your host loads once a turn), for the repair agent's
   rows too. If it is refused, report the error; the rows stay in `<out>`.

7. **The history app:** `R publish-recording`, after `R end`, even when the
   run stopped early. It builds into the history package that holds `[storage]
   dir`, or the copy `--package` names. `build-history-app.md` says
   whether this run needs a rebuild. With a model pull request, rebuild after
   `R pr`.

The number for people is the test group of the confirm check (or of the last
kept candidate's check): no decision looked at it. A set with only working
questions has none: report the working number, labelled, say every decision
read those questions, and name adding holdout and test questions as the next
step.

**Reply:** this run's page in the history app; then each candidate (targets
and why, its selection, gained, lost and net, and kept with your
explanation, dropped with the failed rules, or undecided with its reason);
the confirm check; and the pull request or where the kept edits are.
