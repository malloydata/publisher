# Nightly quality improve

Follow your `quality-optimizer` skill: it says how to find `<skills>` and `<set>`,
and the rules that hold on every task.

Measure the package's answer quality, then try to raise it, and
open one pull request for the edits that are kept.

1. The model's repository must have nothing uncommitted. Check with
   `git status --porcelain`. If it prints anything, report that and stop: the
   run edits those files, and you must not stash or discard work that
   is not yours.
2. If your host has a skill that fetches the day's request logs for this
   package, add the questions people actually asked by the `eval-loop`
   skill's `workflows/sample-logs.md`, and handle the logs as its
   `reference/log-scrape.md` says under "Handling what logs contain":
   - Save the pull in the set's workdir, outside the model's repository. It
     holds who asked, and it never goes into a commit.
   - The `R sample-logs` commands add and seal the new cases. Do not open or
     edit `cases.jsonl` yourself.
   - When you review the pick, drop any question that names a person or holds
     an email address, an account or customer id, or other personal data. Do
     not reword it. Say how many you dropped.
   - Before you commit, read each new question in the diff once more for
     personal data. Commit the new cases only when none is left, then go on
     to step 3.

   A case with no verified answer is not scored. With no such skill, skip
   this step and say so.
3. Follow the `eval-loop` skill's `workflows/improve-quality.md`, by its one
   command. Start the two servers first, with the model's in watch mode, as
   the skill's `reference/optimizing-locally.md` says:

       python3 <skills>/eval-loop/scripts/eval.py serve model --set <set> --watch-env <env> --reinit
       python3 <skills>/eval-loop/scripts/eval.py serve truth --set <set>
       python3 <skills>/eval-loop/scripts/eval.py optimize --set <set> --budget-usd 25 --max-candidates 1

   `<env>` is `[model] environment` in the set's `eval.toml`. The run measures
   the model, diagnoses what failed, has one agent make one edit, and measures
   again. The keep rule decides. An edit that is not kept is taken back out of
   the model's files.
4. Read what the run stored with `R show`, and the last lines it printed. They
   say what happened to the edit.
5. If an edit was kept, or a definition proposed, open one pull request as
   step 5 of `improve-quality.md` says: from the branch `R definitions` names,
   else commit the model's files on a new branch. Then push that branch. The body is
   the file the run wrote, `<out>/pull-request.md`. It names a production
   question only by its case id. Read it before you use it, and take out any
   user's question or data value that an evidence line quotes. Then `R pr --url <url>`. If you cannot push or
   open one, name the branch and say why.
6. Stop the two servers you started (`eval.py serve model --stop --set <set>`,
   and the same for `truth`).

Report:

- Tonight's number: the pass rate of the model as it stood before the edit.
- The edit: what it changed and why, and whether it was kept, dropped or
  left undecided.
- If dropped or undecided, the rule or the reason, in the run's words.
- If no edit was tried, why. A golden the run holds for a person is a finding
  about the set: name the cases and say a person has to settle them.
- The pull request's link, or the branch and why there is no pull request.

Never merge the pull request and never publish. Do not make a second edit by hand when the
run's edit was dropped: the run recorded the drop, so
the next night starts from it.

Done when the run has ended, and a kept edit is in one open pull
request, or on a branch your report names with why it has none.
