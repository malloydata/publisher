<!-- The states a question and its golden move through, and which command writes each move. The one home of the golden statuses and which are scored. Read it when a set changes: a review, a repair, a new or retired question. -->

# Set states

Each move from one state to another has one writer. Every change is a new row
with a higher revision, never an edit, and you never number one by hand.

## Revisions

- Every writer of a `case` or `golden` row (`R set-rows`, `R repair`,
  `R review`, and each run storing the set it measured) numbers it one above
  every stored revision of that question and above the set file's own number
  (`next_revision` in `record.py`). A row the same as its latest stored row is
  not written again.
- `R` reads the rows in `<out>` and, with local storage, in the store. With a
  loader command it cannot read the host's storage back, so the set file's
  number is the floor: pull the set (`pull_set.py`) before you edit it.
- Each row carries `content_sha`, part of its `key`, so two contents at one
  revision are both kept and the one written later (`at`) is read. A review
  records the `golden_sha` it decided and settles that content only. An
  answer records the `golden_revision` and `golden_sha` it was scored against.
- A batch is loaded once, by its name. A batch written again after it was
  loaded goes under the next name (`<batch>_w2`). Never edit a batch file.

## A question (`case.state`)

- `selected`: measured. `R sample-logs keys` and `R set-rows` store a new
  question as `selected`.
- `retired`: kept, not measured, and not sampled from the logs again.
  `R review --retire` moves a question there and `R review --select` brings it
  back. A person decides both; you run the verb. A person may let an agent
  decide a held question instead: the repair agent then retires it, or
  rewords it when it is wrong, with `R repair --decide` (`repair-agent.md`,
  step 5).

A question's group (`case.split`) is given once, when it enters the set, and
moves only from holdout or test to working (`sizing-a-set.md`, "Splitting").
Storage ignores any other move.

## Where the approved goldens are

With an approved set in a repository (`pull_set.py --base <folder>`), a golden
is approved by a pull request a person merges, and the folder's set is the one
scored. What storage has beyond it is a **proposal**: a golden or question a run
repaired, a question from the logs, a golden a route gave another value for, a
question a person retired, and a person's review of a golden the folder holds. It
is stored at once, so a resume has it, and no later run uses it. It waits until
a person rejects it or the folder has taken it in. Each run's proposal waits on
its own, and another change to the same golden in the folder does not settle it.
The pull names each by id, field and run
(`<set>/waiting.json`, never a value), and `R show` and `R end` say how many.

A run keeps the questions and goldens it measured, and its own repairs, until it
ends. What a pull request changes meanwhile is named in its report and used by
the next run. On a new machine, pull with `--workflow <W>` before
`R begin --resume <W>`, which refuses any other set.

A person takes the proposals in with one command, reads the diff and opens a
pull request:

    python3 pull_set.py --target <target> --base <approved set> --out <approved set> \
      --take-waiting --publisher <url> --environment <env>

Do not measure from this folder until the pull request is merged. When two runs
changed one question, the newest goes in and the other goes on waiting: reject
it, or the next `--take-waiting` puts it over the merged one. The folder keeps
its own split and tags for a question. Its `waiting.json` records, by hash, what
was taken in: commit it with the change.

To turn one down, pull a copy with `--take-waiting` (another `--out`), then
`R review --reject <qid>`, `--retire <qid>` for a new question, or
`--select <qid>` for one retired. `R begin` refuses to measure such a copy:
nobody has approved what is in it. A `provisional` golden is not scored and has
no review: leave it out of the pull request.

With no `--base`, storage is the set's only home: the newest stored golden is
scored, and the pull says nobody approved it in a pull request.

## A golden (`golden.status`)

The statuses are `STATUSES` in `scripts/boxes/golden_rules.py`. A run scores
only `verified` and `repaired` (`golden_rules.scorable`). A golden with no
status reads as `provisional`.

| Status | Scored | Written by |
|---|---|---|
| `verified` | yes | `verify_goldens.py --promote`, `R sample-logs keys` and `R measure`, when an agent that did not write the golden confirms its value (`verifiedBy` says what gave it), or two different queries confirm a refusal; `R review --accept` |
| `repaired` | yes (with an approved set, by its own run alone until a pull request takes it in), and reported both with and without it until a person reviews it | `R repair` during a workflow run, when it repairs the golden or the rubric, or rewords the question (`repair-agent.md`) |
| `needs_review` | no | `R sample-logs keys` for every golden it does not store as `verified` or `provisional`, `R measure` before a baseline check when every route of a golden gives another value, and `R repair --hold`. `needsReviewBecause` says why: `disagreed` (its query on the model and its raw data query give different values; both are kept, and `golden_routes.py disagreements` shows a person both queries and the shape of what each gave, to say which is wrong, and `golden_routes.py resolve` settles it with a reason), `unchecked` (no query gave its value where it could be checked, or the agent that checked it called it wrong or could not tell) or `held` (the repair agent held it). A held question ends the workflow run "Incomplete: needs a person" |
| `provisional` | no | an imported or derived golden before `verify_goldens.py --promote`, or one stored with `R set-rows` as it was; `R sample-logs keys` for a golden whose check had no usable answer, which can be asked again |
| `invalid`, `ambiguous`, `verified_wrong` | no | `R review --reject` (as `invalid`); otherwise a person settles these through `golden-side-door.md` |

A person leaves `needs_review` or `repaired` with `R review`: `--accept` reads
as verified, `--reject` as `invalid`. A later review of the same revision wins,
so a rejection can be reversed.

What a golden needs to become `verified` is in `skill:eval-import`,
`reference/deriving-a-golden.md`. A provisional or invalid golden becomes
scored only by a new revision. No verb writes one for a question already in
the set: say so when a person asks for a golden to be derived again.
