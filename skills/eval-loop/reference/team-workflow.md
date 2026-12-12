<!-- How a person or a team uses the loop day to day: tag cases, fix on a slice, accept, and let full runs record each version. Read this first; the other reference files are the detail behind each step. -->

# Working the loop, alone or as a team

Two kinds of run do two different jobs. Keep them apart and the loop stays
cheap.

- **An experiment** asks "does this change fix that?" It runs a slice of the
  set, a few cases, as often as you like. It is yours, and it stays on your
  machine.
- **A record** asks "how good is this version?" It runs the whole set on the
  main line, less often: on a schedule, or after a publish. It is the team's,
  and it is what every experiment is compared with.

You never re-run a full baseline to try an idea. You run the idea on a slice
and compare it with the newest record.

## Once per set

```bash
E="python3 skills/eval-loop/scripts/eval.py"
$E check --set <set>                  # names every gap; ready when it says so
$E serve model --set <set>            # no Publisher clone needed: see setting-up-a-set.md
$E serve truth --set <set>
$E verify --set <set> --promote       # each key derived twice, then trusted
$E run --set <set> --label baseline-01   # the first record
```

Tag every case by what it exercises (`tags` in cases.jsonl: `join`,
`time-window`, `ambiguous-docs`, whatever your failures turn out to be about),
and name the slices you work on in `slices.json`. Tags are yours: they are the
categories of failure your model has, and nothing generic replaces them.

## An experiment

```bash
$E experiment start tip-fix --set <set>          # your edit, served beside the main package
$E run --set <set> --experiment tip-fix --slice tips --label tip-01
$E run --set <set> --experiment tip-fix --slice tips --label tip-02
$E accept --set <set> --run tip-01 --run tip-02  # against the newest record
$E experiment stop tip-fix --set <set>
```

1. **Watch it fail first.** The slice holds the cases the edit is meant to
   fix, a few that pass and must keep passing, and some holdout cases. It is
   named in `slices.json` before any verdict exists.
2. **Make the change** in the model or its docs. `experiment start` serves it
   as `<package>.<name>` on the same server, so the main package, and the
   record measured on it, stay as they were. Several experiments can run at
   once.
3. **Watch it pass, twice.** Two runs with fresh answerers, because one pass
   can be luck.
4. **Accept.** `eval.py accept` checks the rules (keep-rule.md): over every
   working (dev) question, the pass rate rises and more questions gain than
   lose; no holdout question that passed every baseline try fails twice now;
   holdout cases were answered; nothing but the model changed. The targets need
   3 tries a side (5 for one target), but their own pass rate decides nothing.
   A lost question that passed every try before, or one tagged `critical`,
   asks you for a written reason (`R decide --explain`). It prints a commit message
   naming the runs. Exit 4 means more runs are needed: rerun the cases it
   names and check again with every run named. Exit 5 is undecided
   (inconclusive), which is not a rejection. A speed edit is decided on a query
   replay instead (query-performance.md).

When it is dropped, change the edit or let it go. The record is untouched
either way.

Either way the check is written to `attempts.jsonl` beside the cases: what was
tried, on which cases, whether it was kept, dropped or left undecided, and why.
Commit that file with the set. It is how the next person, or the next night's
improve run, learns that an edit was already tried: the improve step shows the
attempts at a cluster's cases to the agent editing for it, and stops before
re-asking for an edit identical to a dropped one, or one that writes a case's
expected value into a doc, until you give a reason (`--repeat-ok`,
`--leak-ok`, with `--why`).

Before the agent runs at all, a retrieval problem can be fixed cheaper:
`eval.py replay` re-asks `get_context` the stored questions with no answerer
(retrieval-replay.md).

## A record

```bash
$E publish --set <set>                # the accepted edits, served and built
$E routine --kind quality --set <set> # check, verify, run, diagnose, package, history, share
$E routine --kind speed --set <set>   # time the stored queries, diagnose, package, history, share
```

`publish` puts the model on disk in front of the answerer: it publishes the
package (with `versioning = true`, as the version its publisher.json names),
confirms it loaded, and builds anything it persists.

There are two routines, and each reports one number. `--kind quality` answers
and scores the whole set: its number is the pass rate. `--kind speed` times
the stored queries again and compares them with the last record replay: its
number is their total time. Neither needs the other on the same night, and a
speed routine spends no model tokens. Run them on a schedule, or after each
publish. Each is one command so that whatever runs it, a person, CI or an
agent, needs nothing else: `--serve` starts the servers and stops the ones it
started.

### Improve mode

`routine --kind quality --mode improve` does the run above and then acts on its
diagnosis. For the largest cluster the model's repository owns:

1. One agent makes one smallest edit. It probes the edit as an experiment
   beside the main package, so the record's package is never touched and the
   server does not need watch mode.
2. The edit is committed on a new branch, `eval/<label>`, and served as an
   experiment.
3. The cases it aimed at are asked twice, with every holdout case and every
   case sharing a tag with a target.
4. `accept` checks the rules against the night's own run. When it needs more
   tries (one target needs 5 a side, more targets 3), the reruns it names are
   run, and it checks again. The edit's reruns are on its experiment. The
   baseline's are on a second experiment made from the commit the night
   measured, because the main package may serve the edit by now (a watched
   package serves the working tree). Each round runs as many tries as R
   decide would (at most 3 a side). After two rounds of reruns the check is
   `--final`. Then the edit is decided as `R decide` decides it
   (`keep-rule.md`): kept, dropped or undecided. A trigger that asks for a
   written reason leaves it undecided, since nobody is there to write one.
   - A run whose judge failed on more than half its cases has no number. It is
     run once more. When the judge fails again, the edit is undecided.
   - When the baseline's runs did not all serve one model, the edit is
     undecided.
   - When `accept` cannot check at all (exit 3), the edit is undecided,
     with `accept`'s own reason.
5. A kept edit stays on the branch with the acceptance in its commit
   message. A dropped or undecided one is taken off. Either way the
   attempt is one line in `attempts.jsonl`, committed on that branch.

It ends on the branch it started on. What it leaves is `eval/<label>`: open a
pull request from it. It never pushes, publishes or merges. `--max-edits 3`
tries three clusters, each on top of the last kept one; the default is
one, so a night's change in score has one cause. It stops early after
`--max-rejected` edits dropped in a row (an undecided edit is not a drop),
or at `--max-cost-usd` (`../scripts/boxes/loop_rules.py`).

It needs the model's repository to have nothing uncommitted anywhere in it,
and checks before the run starts, so a dirty repository costs nothing (exit 3).
It costs the run, one improving agent per edit, two runs of the edit's
cases, and the reruns the acceptance check asks for (at most two rounds, each
at most six runs a side of the cases it names). An edit's cost counts every
run it started: the baseline's reruns, a judge retry, and a run that stopped
part way. `--max-cost-usd` covers all of it: no edit is tried once the run and the
edits so far have reached it. It is checked before each edit, so the last edit
can pass it by what one edit costs. Each edit's cost is in the result file.

A routine shares its run last, after the diagnosis is written into it, and
writes what happened to `<workdir>/routines/<label>.json`: the kind, the
number, each step with its exit code and seconds, whether the run was shared,
and the reason it ended. A label already used (a run or a routine of that name)
is refused before anything runs, exit 3; the default label is the kind and the
UTC time to the second. Its exit status says whether the number can be used:

A quality routine answers a voided case once more before it scores: one cut
off at the turn cap (at double the cap), or one whose isolation broke. A case
voided twice is left out of the rate and named in the result, so one case that
will not finish does not stop the record moving.

`--max-cost-usd 20` bounds what a quality routine spends on the model. Answering
stops once answerers have cost that much: attempts already running finish, so
it can pass the cap by up to `--parallel` cases, and the run has no number. A
run that finished at or over the cap keeps its number and is not diagnosed,
because a diagnosis costs an agent per failure. The result file carries what
the answerers, the judge and the diagnosis each cost.

| Exit | Meaning |
| --- | --- |
| 0 | Done. The number is recorded. |
| 1 | A step failed. Nothing after it ran. |
| 3 | Could not start: the set's config, or no run to take queries from. |
| 4 | Done, and a person should look: a case was voided twice and left out of the rate, the diagnosis was skipped at the cost cap, a stored answer's rows changed, or a query errored. The number is recorded. |
| 5 | The run did not finish, stopped at the cost cap, more than half its cases are voided or could not be judged, or no case was decided, so there is no number. |

`eval.py versions` shows how each version scored and how fast its queries
ran. `eval.py history` builds the same as a page, which opens with one line per
routine: its kind and mode, its number, whether the number can be used, what it
cost with its edits, and the branch any accepted edit is on.

## Alone, or as a team

The commands are the same. The only difference is a `[store]` in eval.toml,
where finished runs are shared:

| You are | eval.toml | What happens |
|---|---|---|
| alone | nothing | runs stay in your workdir |
| a team with a shared folder or bucket | `[store] path = "..."` | every record is pushed when it finishes; `--baseline record` pulls the newest one before it compares |
| a team on anything else | `[store] push / pull / list` commands | the same, through your commands |

The rules hold everywhere:

- A run is shared whole, once, and never changes after.
- Records share themselves. An experiment stays yours unless you
  `eval.py push` it.
- Runs never go in git. The set does, beside the package; the runs do not
  (sharing-runs.md).
- The store holds the answer key, so the agent under test must not be able
  to read it.

## When the set changes

Editing a case, a key or a convention does not throw the record away. A
comparison sets aside each case whose question or key changed since the
record and compares the rest, so you keep working against the same record
until the next one replaces it.
