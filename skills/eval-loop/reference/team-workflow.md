<!-- How a person or a team uses the loop day to day: tag cases, fix on a slice, accept, and let full runs record each version. Read this first; the other reference files are the detail behind each step. -->

# Working the loop, alone or as a team

Two kinds of run do two jobs:

- **An experiment** asks "does this change fix that?" It runs a slice of the
  set, as often as you like, on your machine.
- **A record** asks "how good is this version?" It runs the whole set on the
  main line, on a schedule or after a publish. Every experiment is compared
  with the newest record.

Never re-run a full baseline to try an idea: run it on a slice and compare with
the newest record.

## Once per set

```bash
E="python3 skills/eval-loop/scripts/eval.py"
$E check --set <set>                  # names every gap; ready when it says so
$E serve model --set <set>            # no Publisher clone needed: see setting-up-a-set.md
$E serve truth --set <set>
$E verify --set <set> --promote       # paid: an agent that did not write a golden checks it
$E run --set <set> --label baseline-01   # the first record
```

Tag every case by what it exercises (`tags` in cases.jsonl: `join`,
`time-window`, whatever your failures are about), and name the slices you work
on in `slices.json`.

## An experiment

```bash
$E experiment start tip-fix --set <set>          # your edit, served beside the main package
$E run --set <set> --experiment tip-fix --slice tips --label tip-01
$E run --set <set> --experiment tip-fix --slice tips --label tip-02
$E accept --set <set> --run tip-01 --run tip-02  # against the newest record
$E experiment stop tip-fix --set <set>
```

1. **Watch it fail first.** The slice, named in `slices.json` before any
   verdict exists, holds the cases the edit should fix, a few that must keep
   passing, and some holdout cases.
2. **Make the change.** `experiment start` serves it as `<package>.<name>` on
   the same server, so the main package and its record stay as they were.
   Several experiments can run at once.
3. **Watch it pass, twice.** Two runs with fresh answerers.
4. **Accept.** `eval.py accept` applies the keep rule (`keep-rule.md`). A
   trigger asks for a written reason (`R decide --explain`). It prints a commit
   message naming the runs. Exit 4: rerun the cases it names and check again
   with every run named. Exit 5: undecided, not a drop. A speed edit is
   decided on a query replay (`query-performance.md`).

Every check is written to `attempts.jsonl` beside the cases: what was tried, on
which cases, the decision, and why. Commit it with the set. The
improve step shows these attempts to the agent editing for a cluster, and stops
before an edit identical to a dropped one, or one that writes a case's expected
value into a doc, until you give a reason (`--repeat-ok`, `--leak-ok`, with
`--why`).

A retrieval problem is cheaper to fix first with `eval.py replay`
(`retrieval-replay.md`).

## A record

```bash
$E publish --set <set>                # the accepted edits, served and built
$E routine --kind quality --set <set> # check, verify, run, diagnose, package, history, share
$E routine --kind speed --set <set>   # time the stored queries, diagnose, package, history, share
```

`publish` publishes the package (with `versioning = true`, as the version its
publisher.json names), confirms it loaded, and builds what it persists.

`--kind quality` answers and scores the whole set; its number is the pass rate.
`--kind speed` times the stored queries against the last record replay; its
number is their total time, and it spends no model tokens. `--serve` starts the
servers and stops the ones it started, so a person, CI or an agent needs
nothing else.

### Improve mode

`routine --kind quality --mode improve` does the run above, then, for the
largest cluster the model's repository owns:

1. One agent makes one smallest edit, probed as an experiment beside the main
   package (no watch mode needed).
2. The edit is committed on a new branch, `eval/<label>`, and served as an
   experiment.
3. The aimed cases are asked twice, with every holdout case and every case
   sharing a tag with a target.
4. `accept` checks against the night's run, and the reruns it names are run
   (the baseline's on an experiment made from the measured commit). After two
   rounds of reruns the check is `--final`. The edit is then decided as `R decide`
   decides (`keep-rule.md`). A trigger that asks for a
   written reason leaves it undecided, since nobody is there to write one. A
   run with no number (`reference/measurement.md`), a baseline whose runs did
   not all serve one model, or an `accept` exit 3 leaves it undecided.
5. A kept edit stays on the branch with the acceptance in its commit message;
   a dropped or undecided one is taken off. Either way the attempt is one line
   in `attempts.jsonl`, committed on that branch.

It ends on the branch it started on and never pushes, publishes or merges;
open a pull request from `eval/<label>`. `--max-edits 3` tries three clusters,
each on top of the last kept one (default one). It stops after `--max-rejected`
edits dropped in a row, or at `--max-cost-usd` (`../scripts/boxes/loop_rules.py`).
It needs a model repository with nothing uncommitted (checked first, exit 3).

`--max-cost-usd` covers the run, each improving agent, and every rerun. It is
checked before each edit, so the last edit can pass it by one edit's cost.
Answering stops once answerers reach it (running attempts finish, so it can
pass by up to `--parallel` cases) and the run has no number; a run that
finished at or over the cap keeps its number and is not diagnosed. Each cost is
in the result file. Voided cases are answered once more before scoring
(`reference/measurement.md`).

A routine writes `<workdir>/routines/<label>.json`: the kind, the number, each
step with its exit code and seconds, whether the run was shared, and why it
ended. A label already used is refused (exit 3); the default label is the kind
and the UTC time.

| Exit | Meaning |
| --- | --- |
| 0 | Done. The number is recorded. |
| 1 | A step failed. Nothing after it ran. |
| 3 | Could not start: the set's config, or no run to take queries from. |
| 4 | Done, and a person should look: a case was voided twice and left out of the rate, the diagnosis was skipped at the cost cap, a stored answer's rows changed, or a query errored. The number is recorded. |
| 5 | No number: the run did not finish, stopped at the cost cap, too many cases were voided or unjudged, or no case was decided. |

`eval.py versions` shows how each version scored and how fast its queries ran.
`eval.py history` builds a page that opens with one line per routine.

## Alone, or as a team

The only difference is a `[store]` in eval.toml (`sharing-runs.md`):

| You are | eval.toml | What happens |
|---|---|---|
| alone | nothing | runs stay in your workdir |
| a team with a shared folder or bucket | `[store] path = "..."` | every record is pushed when it finishes; `--baseline record` pulls the newest one before it compares |
| a team on anything else | `[store] push / pull / list` commands | the same, through your commands |

A run is shared whole, once, and never changes. Records share themselves; an
experiment stays yours unless you `eval.py push` it. Runs never go in git. The
store holds the golden, so the agent under test must not read it.

## When the set changes

Editing a case, a golden or a convention keeps the record: a comparison sets
aside each case whose question or golden changed and compares the rest.
