---
name: eval-improve
description: 'Make the smallest safe edit that closes a diagnosed gap the model repo owns: a Malloy model edit, or a package skill in the default skill set. Every factual claim carries a probe receipt. Use after eval-diagnose, or when asked to fix a model so an agent can discover the right answer. Never accepts its own edit; the acceptance check belongs to eval-loop. Does not decide whether an answer was wrong (eval-answer) or why (eval-diagnose).'
---

# Improve the Model

Takes an issue with `owner: model` or `owner: package-skill` and produces **one
smallest edit** that closes the gap. Every factual claim is backed by a query
you ran.

The two owners license different edits and are never interchangeable:

- **`model`** changes what the data means or how it is described:
  a `.malloy` file.
- **`package-skill`** changes what the agent is told about using this package:
  a skill in the package's `default` skill set (`skillSets.default.path` in
  `publisher.json`). A root `skills/` folder reaches the answerer only if the
  `default` set is declared at it. Use it
  for a rule that spans entities or is not a property of any one of them. A fact
  about a single field belongs in that field's `#(doc)`, which reaches every
  agent whether or not it loaded a guide.

Both live in the model repo, so one git commit checkpoints and rolls back
either.

**Two hard boundaries:**

1. **No diagnosis evidence, no edit.** If the issue cannot name a concrete gap
   with a trace or probe, record that and stop. Edits from an empty diagnosis
   have been the inert and wrong ones.
2. **This skill never accepts its own edit.** You propose and verify. The
   acceptance check
   in `skill:eval-loop` admits or reverts. An improver writing the query it
   already knows proves the fix is possible, not that the next blind agent
   will find it.

## Step 0: What the evidence entitles you to change

| Evidence | Edits permitted |
|---|---|
| Verified golden, or a user who states the answer | Any tier. Probes required. Check the golden first. |
| Wrong answer, then a corrected one the user accepted | Prefer docs over structure. The diff between attempts is the missing knowledge. |
| User accepted, later contradicted | Docs, labels, index only. No structural change. |
| Doubt only, or retrieval-only (no verdict) | Docs, labels, index only, and only where the transcript shows a concrete confusion. |
| Silence | **No edit.** |

A `package-skill` edit sits at the docs tier throughout: it is permitted
wherever the table permits docs, and never on silence. It is the easiest artifact
in this loop to overfit, because it is prompt text sitting next to the question
it just failed, so the expert test in Step 1 applies to it word for word.

Do not edit for `BAD-GOLDEN` or `AMBIGUOUS-GOLDEN`. Those are the
golden side door in `skill:eval-loop`: repair or hold the golden, bump
`goldenRevision` on the case, and open a new baseline run. Being right and unmatched
beats encoding a defect or an unsettled key. Do not edit for an `agent-skill`,
retrieval, or dataset owner: `agent-skill` means the shared skill, which is not
in this repo, and widening it by editing one package's copy hides the gap from
every other package.

## Step 1: What a correct answer may teach

Encode what a domain expert would volunteer unprompted: systems of record,
vocabulary to stored codes, what a metric means and at what grain, which
relationship is the real one.

The expert test, per edit: *would a domain expert have said this about their
data with no question in front of them?* Reject:

- a field that hard-codes this question's filter and serves no other question
- this question's text, qid, or expected numbers in a doc, comment, or name
- a join copied from a golden's query that you have not probed as a real relationship

The golden is a hypothesis source. The data is still the verifier.

## Step 2: Probe receipts

Every structural claim needs a query you ran: join key, primary key, filter
value existence, snapshot assumption, value space, cardinality.

```malloy
run: t -> { aggregate: row_count is count(), distinct_keys is count(col) }
run: b -> { group_by: k; aggregate: n is count(); order_by: n desc; limit: 5 }
run: t -> { group_by: col; aggregate: n is count(); order_by: n desc; limit: 5 }
```

Run probes in Malloy, against the raw tables (the truth package, or a bare
`connection.table()` source), never as SQL. The second line is the join probe:
any `n` above 1 means `k` is not a golden on `b`, so a `join_one` on it fans out.

A false `primary_key` compiles and silently corrupts every aggregate. Of one
pilot's 11 accepted edits, 4 of 5 wrong ones died to a single
`COUNT(*)` vs `COUNT(DISTINCT …)` probe that was never run.

**A package-skill edit still needs probes, for a different reason.** It makes no
claim about a join key, so there is nothing structural to verify, and the
`probes` array can legitimately be short. But a guide that states a fact about
the data is asserting it to every agent that reads it, with no compiler and no
query to contradict it. Probe every number and every claim about what a measure
counts before writing it into a guide, exactly as you would before writing it
into a `#(doc)`. A guide that quotes a stale figure is worse than one that
quotes none: it is confidently wrong at the moment of use.

Its reload receipt is the ordinary one. Skill files are part of the package's
content hash, so a skill-only edit moves `sourceContentSha` and an unchanged sha
means the edit did not reach what is served. After the reload, read the guide
back from the server and confirm it is your text.

Compile-check the edit before saving (scope `file` for an edit), then reload
the package. Confirm it is not serving a stale model. A check at scope
`append` can answer 403 `INHERITED_FILTER_UNVERIFIED` for a source imported
from a file whose base has a `where:`, while `/query` serves the same query.
That is a Publisher bug: check again at scope `file` (the model's text plus
the query), and say you did.

This step needs a target you control: a local server, or a host that can
execute a draft. A run whose answerers queried a published model cannot be
improved in place, because publishing to score an edit is not something this
loop does. `skill:eval-loop` picks the target before the run starts, so if you
have arrived here against a published target, stop and say so rather than
publishing.

Know which copy of the file the server actually reads. Hosts commonly serve a
copy of the package rather than your working tree, so editing the model repo
and reloading changes nothing: the reload succeeds, and a verification probe
quietly tests the old model. Confirm the edit reached what is served before
you trust a probe, and keep the model repo the source of truth that gets
committed. On open-source Publisher, a package outside a watch-mounted
environment is a published version, which is immutable: a reload answers it
`mode: unchanged` and never reads your files. Serve the model in watch mode
(`eval.py serve model --set <set> --watch-env <env> --reinit`, then
`improve.py --watch-mode`). Other hosts distinguish a draft from a published version.

## Step 3: One smallest edit

Prefer edits that add no new sources. New sources compete for retrieval and
displace answers that already worked. One exception: when many questions need
the same concept and the model makes every answerer derive it (a `season`
that each question must compute from a code), a dimension that names it is
better than a doc telling every answerer how to derive it.

| Rank | Edit |
|---|---|
| 1 | Disambiguating doc on confusable siblings: "use X for …, Y when …" |
| 2 | Named dimension or measure in user vocabulary |
| 3 | Doc reword, rename, or `#(index)` annotation (on a dimension, on its own line) |
| 4 | Declared join on a *probed* key |
| 5 | A new source: last resort, at most one |

For a `package-skill` issue the ranking is the same shape, and rung 1 is still
the model: if the fact fits on one entity's `#(doc)`, put it there instead. A
guide is the right home only for what a doc cannot hold, and it reaches only the
agents that read it.

### Four ways a doc edit backfires, each measured

**Do not put an emphatic claim next to an unsettled one.** A dimension doc was
changed to read "The metric is the same either way: cumulative reach PERCENT OF
TOTAL", to settle the *shape* of an output. On a question naming no metric the
agent read it as settling *which metric* and silently picked one -- the exact
failure its golden forbade. The "there is no default, ask" note was on the
*source*; the emphatic sentence was on the *dimension*, so an agent reading the
dimension got the claim without the caveat. Put the caveat adjacent to the
claim, not one level up, and say what the claim does **not** settle.

**Do not leave two docs disagreeing about a default.** In the same package a
view described itself as "DEFAULT for any unqualified X ask" while its own
source said there is no default and the agent must ask. Whichever the agent
reads first wins. After adding a "no default" note anywhere, grep the package
for the old claim -- ours survived in three places and was found by reading what
`get_context` returns, not the file.

**Do not copy an expression into its own documentation.** The tempting fix for
"the agent rebuilt this calculation wrong" is to paste the working expression
into the view's `#(doc)`. That puts it in two places kept in sync by hand and
the doc goes stale silently. State the invariants instead -- what must stay true
at any parameterisation -- and name the view to reuse.

**Do not introduce a first-of-its-kind construct for a handful of cases.** A
parameterized view was considered for three failures; the experimental flag was
declared but **zero of the package's 33 sources had ever taken a parameter**.
Generalising an existing view reached the same place without teaching everyone
a new shape.

Make the correct thing the default. Guidance phrased as a caveat
("pair with X", "note that Y also includes Z") is retrieved, read, and
declined. A source parameter or named measure that is already the safe
scope does not invite a judgment call.

You cannot append guidance to every field for free. Doc length trades
against the entity's own rank. A declared join is invisible to retrieval;
put the rule on the entities agents search for.

Follow the `malloy-gotchas-modeling` skill so the edit does not introduce a
new modeling mistake. `improve.py` installs it with the rest of the `modeling`
manifest group, so it is loaded alongside this skill rather than reached from
here.

### A speed edit (component `performance`)

An issue from a query replay (`SLOW-QUERY`, `HOT-SOURCE`, `TABLE-REFUSED`) is a speed gap,
not a wrong answer. Its edit adds a table that answers the issue's queries, or
fixes the refusal the build plan reported. Write it with the
`malloy-materialization` skill (in the `modeling` manifest group, not the
`eval` group), which covers each annotation, chaining, and the access-filter
cases where a table must not be added at all.

Pick the annotation from each query's `shape` (its path report: `groupedBy`,
`filteredBy`, `measures`):

- **`#(rollup) grain=[...]` on the measures** when the queries aggregate. The
  grain must hold every field the queries group or filter by, and every
  measure they use must be one a rollup can merge (sum, count, min, max and
  arithmetic over them; not `avg`, `count(distinct)` or `stddev`). One grain
  that covers several queries beats one table per query.
- **`#(materialize)` on the source** when the queries read rows, or the
  source is slow to compute. Not over a base that declares measures, views or
  joins: that table is built and never read (`fields_not_carried`).
- **`#@ persist` on a view or a named query** when one call dominates.
  Only there: a source takes `#(materialize)`, never `#@ persist`, and a
  rollup is always `#(rollup)`, never `#@ preaggregate`. Improve mode and
  `simulate --candidate` refuse an edit that adds either.

That list is the rule when `[performance] table_storage` is `warehouse`. The
rule for every mode, including where no table may be built in the warehouse,
is in eval-loop's `reference/latency-concepts.md`.

**Annotations first.** Add annotations to the model as it is. A change to its
shape (a new, split or extracted source, a restructured join, a field moved)
is the last resort: propose it with its diff, and make it only when the person
approves that change by itself, in improve mode too.

**A candidate's speed is a prediction until its table is built and replayed.**
Before that, say what is known and how: which queries it answers, and the
time and cost it should save, each marked exact, predicted or not knowable
here (the `basis` simulate writes on every option). Check a candidate without
building it: `simulate --candidate` dry-runs the edited package and reads its
materialization summary. On a local server started with
`--watch-env <env> --materialize-simulate` over direct warehouse connections,
also replay the workload against the edited package and pass that replay as
`simulate --served`: the router's own choice for each query is then exact.
Without simulation (a hosted server, or a connection through a host's proxy,
which simulation does not predict yet), coverage is the grain rule's,
predicted, and the dry run's verdicts are the server's word on what builds.

`skipped` says why an existing table did not answer: `GRAIN_TOO_COARSE` names
a field the grain lacks, `MISSING_FIELD` a measure it does not store. Fix that
before adding another table. The acceptance check requires the targeted
queries to be answered by your table, so a table they cannot use is rejected.

Two differences from every other edit here:

1. **Propose it, then wait for the user.** A stored table costs storage and
   a rebuild on every refresh, and whether that is worth the speedup is the
   user's call. Show the annotation, the issue's queries and their times, and
   the source's build cost from its materialization history. Make the edit only
   when they say yes. `TABLE-NOT-BUILT` needs no edit at all: build and replay.
   The one exception is a run whose prompt says nobody is here to ask (the
   routine's improve mode): then make the edit. It is measured as an
   experiment, left on a branch with its speedup and its build cost in the
   commit message, and approved by whoever merges it.
2. **It changes no name and no doc.** Keep it that way. A speed edit that also
   renames or redocuments something is two edits; split them.

Its acceptance is a query replay, not an answer run (`skill:eval-loop`,
`reference/query-performance.md`).

### Read what was already tried, and keep the answer out of the edit

Your prompt carries the attempts already made on this set, from
`<set>/attempts.jsonl`: each edit put to the acceptance check, whether it was
kept, dropped or left undecided, and the rule it failed if not. Read them
before Step 3.

- Do not make a dropped edit again, and do not make it again in other words.
  If the drop names a regression, your edit has to be one that could not
  cause it. If you think the drop was noise, or something has changed
  since (a repaired golden, a different base), say so in `disagreement` and say
  what differs. The conductor decides whether the same edit is tried again
  (`improve.py --repeat-ok`, with that reason).
- A kept edit is already in the model. Build on it.

Two things about your diff are checked by a script when you finish, and
either one stops the acceptance check until the conductor has looked. It goes
on only with a written reason (`--leak-ok <qid>` or `--repeat-ok <issue>`,
with `--why`), stored on the cluster's result.

- **It states a case's answer.** A number in a line you added that states a
  number some case accepts, at the precision written and by its size, the
  sign ignored: one of three or more significant digits and at least 100 (a
  year is not one), a decimal of three or more significant digits ("$48.23",
  "12.34%" for 0.1234; "$25.00" never states a whole count of 25, since a
  decimal matches only a value with a fraction), or a figure scaled by a suffix or a word (489K, "1.23
  million"). Or a golden query pasted whole. When the case is held out, the
  report names no case and nothing from its golden. It quotes the line your
  edit added, not which figure in it matched, and `--leak-ok` cannot pass
  it: take the figures in that line out. A doc says what a field MEANS and how it is computed. It
  does not say what it currently adds up to. A value in a doc passes the case
  that asks for it and teaches the model nothing, and it is wrong by next
  month.
- **It is the same edit as a rejected attempt**, compared by the lines it adds
  and removes.

## Step 4: Check what your edit did to the golden

An edit that changes what a field *means* can silently invalidate goldens for
questions you were not working on. The rubric still describes the old meaning,
the stored value is still the old number, and **nothing fails** -- the case just
starts scoring wrong, against the model, in the direction of your edit. The set's
own value re-derivation will not catch it either, because it re-runs a
`canonicalQuery` that encodes the same stale definition.

Real instance: fixing `lifetime_orders` from line items to distinct orders was
correct and targeted. It also silently moved `top_customer` (defined over it)
from 108 customers to 87, and left two rubrics asserting the pre-fix behaviour.
Two correct answers were marked wrong for a full run before anyone noticed.

So before handing off, list **every entity whose meaning you changed** -- not
every entity you touched; a doc reword changes no meaning. What you do with
that list depends on which loop you are in.

**You conduct an optimize workflow** (`workflows/improve-quality.md` in
`skill:eval-loop`, the loop run with `R`). You may read the dev goldens and
rubrics in the set's working copy, and never a holdout or test golden: those
are in the set's `held-out/` folder, and the golden audit counts opening it as
a golden read that voids the run (`workflows/concepts.md` in `skill:eval-loop`,
"Who reads which golden"). Do not do steps 1 to 3 below: they would miss
the held-out goldens, which only the repair agent reads. Instead:

- Put the list in the candidate's note (`<out>/notes/<candidate>.md`).
- Measure the candidate on every question (`R measure` with no `--select`),
  not on `focus`. `focus` re-answers only the targets and a guard of earlier
  passes, so a question that reads the changed entity may not be asked.
- Read what `R check` and `R decide` print. A flip classed `key_wrong`, or a
  question `R decide` says is held for repair, is how a golden that encodes the
  old meaning shows up. Start the repair agent for it, as the row "The judge
  doubts a golden" in `concepts.md`, "When something is stuck", says. The goldens
  in this loop are derived on the frozen truth model, not on the target, so
  your edit never moves a stored value: a question can only start failing.

**You were started by `improve.py`** (a plain local run, the five steps in
`skill:eval-loop`). Your prompt names the case file, and you may read it:

1. Grep the case file for the entity name. Any rubric, `canonicalQuery` or
   stated value that mentions it is now in question.
2. For each hit, re-derive the value under the new definition and compare it to
   the stored golden. Different means the golden is stale, not that you are
   wrong.
3. Run the set's golden verification if it has one, which catches the mechanical
   subset (drift, and rubric sentences that contradict the model). `improve.py`
   runs it for you after an edit and needs `--truth-publisher` to do it: the
   goldens are re-derived against the TRUTH package, never against the model you
   just changed, which would let an edit certify its own golden. A verifier
   that could not run at all is reported as a harness failure and never as a
   suspect golden, because sending someone to settle a golden that is fine is the
   most expensive wrong turn this step can cause.

Report every hit as `golden_suspect` in the handoff, with the entity, the case,
and the old and new values. **Do not repair them yourself.** Goldens are the
side door in `skill:eval-loop`, and an improver that edits the golden its own
edit is scored against has removed the only independent check on the edit.

A non-empty `golden_suspect` list blocks the acceptance check until the
conductor settles
each one, because a rerun against stale goldens measures nothing.

## Step 5: Verify, report, hand off

Compile, reload, run one trivial query against each source you touched.
Then record the proposal. Every proposal is recorded, kept or not; a
dropped direction keeps its record. Where it goes depends on the loop:

- **An optimize workflow, run with `R`:** `R candidate` opened the candidate
  before you edited (`improve-quality.md`, step 2.2), and `R decide` records
  what became of it. Write the report below, and anything the next attempt
  should know, in the candidate's note (`<out>/notes/<candidate>.md`). Never
  open or write a run's `events.jsonl` here: it holds the judge's reasons
  for every split, and the golden audit counts naming it as a golden read.
- **Started by `improve.py`:** end your reply with the report and the JSON
  object in `reference/output-contract.md`. `improve.py` turns it into the
  `candidate` event. Do not append one yourself, or the run holds two.
- **A plain local run you conduct by hand,** with no `improve.py`: append a
  `candidate` event to the run's `events.jsonl` (shape in `skill:eval-answer`
  `reference/ledger-schema-events.md`): the files touched, a one-line diff
  summary per file, the issue_ids, probe receipts, and this report.

Then stop and wait for the acceptance check in `skill:eval-loop`: `R decide`
in an optimize workflow, else the `acceptance_check` event the conductor
writes. It accepts or reverts, and **only on accept** checkpoints. This skill
never checkpoints and never self-accepts.

```
COMPONENT / PRIMARY_CODE / OWNER
EVIDENCE:    class you worked from, and how it limited the edit
DISAGREEMENT: NONE, or anything in the diagnosis probing showed was wrong
DIAGNOSIS:   2-3 sentences, written before the edit
EDIT:        one line, or NONE with why
EXPERT-TEST: the business fact this encodes
PROBES:      each probe query and its result
GOLDEN-SUSPECT: NONE, or one line per case: qid, entity, stored -> re-derived
```

`DISAGREEMENT` is load-bearing. An improver that cannot push back encodes
its instructions' mistakes. Report from the files on disk, not from memory.

## Related skills

- `skill:eval-diagnose`: the issue this requires.
- `skill:eval-loop`: the acceptance check that accepts or reverts, then
  checkpoints on accept. Golden hold/repair lives there, not here.
- `skill:eval-answer`: scoring after a blind re-answer.
- The `malloy-gotchas-modeling` skill: mistakes an edit must not introduce.
  It arrives with the `modeling` manifest group, not the `eval` group.
