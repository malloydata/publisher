<!-- The states a question and its golden move through, and which command writes each move. Read it when a set changes: a review, a repair, a new or retired question. -->

# Set states

`workflows/concepts.md`, "Set states", in full.

Each move from one state to another has one writer. Every change is a new
row with a higher revision, never an edit, and you never number one by
hand. Every writer of a new `case` or `golden` row (`R set-rows`, `R repair`,
`R review`, and each run storing the set it measured) numbers it from
storage: one above every stored revision of that question, and above the
set file's own number (`next_revision` in `record.py`). A `case` or `golden`
row the same as its latest stored row is not written again, and a changed one
(a status edited by hand keeps its `goldenRevision`) is stored as the next
revision. `R` reads the rows in `<out>` and, with local storage, in the
store. With a loader command it cannot read the host's storage back, so
the set file's number is the floor: pull the set (`pull_set.py`) before
you edit it, so the file is not behind the host.

Each `case` and `golden` row also carries `content_sha`, a hash of its
content, and the hash is part of its `key`. So two different contents at one
revision (two runs that each wrote revision 2) are both kept, and the one
written later (`at`) is read, whatever order they were loaded in. A review
records the `golden_sha` it decided, and settles that content only: an
accept never carries over to a golden nobody reviewed. An answer records the
`golden_revision` and `golden_sha` it was scored against.

A batch is loaded once, by its name. When a step writes a batch again after
it was loaded or flushed, and its rows changed (a confirm replay decided a
second time, diagnose run again), `R` writes it under the next name,
`<batch>_w2`, so the new rows reach storage. Never edit a batch file by
hand.

A question (`case.state`):

- `selected`: measured. `R sample-logs keys` and `R set-rows` store a new
  question as `selected`.
- `retired`: kept and not measured, and not sampled from the logs again.
  `R review --retire` moves a question there and `R review --select` brings
  it back. A person decides both; you run the verb. A person may instead let
  an agent decide a held question: the repair agent then retires it, or
  rewords it when it is wrong (never because it reads two ways), with
  `R repair --decide`, which records that the agent chose.

A question's group (`case.split`): working (`dev`), holdout or test, given
once when the question enters the set (`scripts/boxes/collect_rules.py`,
`split_for`). It may move one way only: from holdout or test to working, as
a new case revision, for example when a held-out golden was read. Never back,
and never between holdout and test: a golden the loop has read cannot be held
out again. Storage reads each question's group by that rule and ignores any
other move.

A golden (`golden.status`), one of the statuses in `scripts/boxes/golden_rules.py`
(`STATUSES`); a run scores the ones `golden_rules.scorable` names, `verified`
and `repaired`. A golden with no status reads as `provisional`.

- `verified`: scored. `R sample-logs keys` stores a golden as verified only
  when its two derivations returned the same rows on the truth model, or it
  is a refusal that two different queries confirmed.
- `needs_review`: not scored. Every other golden `R sample-logs keys` stores,
  and the repair agent's `R repair --hold`: a question it could not settle,
  which ends the workflow run "Incomplete: needs a person". The golden records
  why, as `needsReviewBecause`: `disagreed` (its two derivations disagreed),
  `unchecked` (no truth model checked it) or `held` (the repair agent held
  it).
  A person leaves this state with `R review`: `--accept` makes it read as
  verified, `--reject` as `invalid`, which is not scored. A later review of
  the same revision wins, so a rejection can be reversed.
- `provisional`: not scored. A golden nobody has checked: an imported or
  derived one before `verify_goldens.py --promote`, or one stored with
  `R set-rows` as it was.
- `invalid`, `ambiguous`, `verified_wrong`: not scored. A person settles
  these through the golden side door (`golden-side-door.md`).
- `repaired`: scored, and waiting for a person. The repair agent stores it
  with `R repair` during a workflow run (`repair-agent.md`), as the
  golden's next revision, when it repairs the golden or the rubric, or rewords the
  question (a new case revision too). `R review --accept` makes it read as verified,
  `--reject` as `invalid`. Until then every number that counts it is also
  reported without it.

A provisional or invalid key becomes scored only by a new revision of the
golden. No verb writes one for a question already in the set yet: say so
when a person asks for a key to be derived again.
