# Nightly quality improve

Follow your `quality-optimizer` skill: it says how to find `<skills>` and `<set>`,
and the rules that hold on every task.

Measure the package's answer quality, then try one edit that raises it, and
open one pull request for an accepted edit.

1. The model's repository must have nothing uncommitted. Check with
   `git status --porcelain`. If it prints anything, report that and stop: the
   routine would refuse to edit, and you must not stash or discard work that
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
     to step 3. The routine needs a clean repository.

   A case with no verified answer is not scored. With no such skill, skip
   this step and say so.
3. Run:

       python3 <skills>/eval-loop/scripts/eval.py routine --kind quality --mode improve --set <set> --serve --max-cost-usd 25

   After the run and its diagnosis, it takes the largest cluster the model's
   repository owns. One agent makes one edit. The edit is asked twice as an
   experiment beside the main package, and the acceptance rules decide.
4. Read the result file. Its `improve` section says what happened to the edit.
5. If it names a branch, push that branch and open one pull request from it
   with the net change. Its title is the edit in one line. Its body is the
   file the routine wrote, `<workdir>/routines/<label>.pr.md`, whose path is
   `prBody` in the result file's `improve` section. Use that file as it is:
   it gives the cases the edit aimed at, the rules it passed and the runs,
   and it names a production question only by its case id, so no user's
   question reaches the pull request. If you cannot push or open one, name
   the branch and say why.

Report:

- Tonight's number, as in the nightly run.
- The edit: what it changed and why, and whether it was accepted, rejected or
  never measured.
- If rejected, the rule it failed, in the routine's words.
- If never measured, why. "The agent doubts the answer key on these cases" is
  a finding about the set: name the cases and say a person has to settle them.
- The pull request's link, or the branch and why there is no pull request.

Never merge the pull request and never publish. Do not make a second edit by hand when the
routine's edit was rejected: the rejection is recorded in `attempts.jsonl` so
the next night starts from it.

Done when the result file exists, and an accepted edit is in one open pull
request, or on a branch your report names with why it has none.
