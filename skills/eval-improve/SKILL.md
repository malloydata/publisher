---
name: eval-improve
description: 'Make the smallest safe model edit, or package skill edit, that closes a diagnosed gap, with a probe behind every claim. Use after eval-diagnose. Never accepts its own edit: the keep rule in eval-loop decides.'
---

# Improve the Model

Takes an issue with `owner: model` or `owner: package-skill` and makes **one
smallest edit** that closes the gap: one edit for the cluster's shared cause,
not one per case. Every factual claim is backed by a query
you ran. The eval loop may carry the edits for several issues in one
candidate, a target per question (eval-loop `workflows/improve-quality.md`,
step 2.1); each is still the smallest edit for its own cause.

- **`model`** changes what the data means or how it is described: a `.malloy`
  file.
- **`package-skill`** changes what the agent is told about this package: a skill
  in the package's `default` skill set (`skillSets.default.path` in
  `publisher.json`; a root `skills/` folder reaches the answerer only if the set
  is declared there). Use it for a rule that spans entities. A fact about one
  field belongs in that field's `#(doc)`, which reaches every agent.

Both live in the model repo, so one git commit checkpoints or rolls back either.

**Two hard boundaries:**

1. **No diagnosis evidence, no edit.** If the issue cannot name a concrete gap
   with a trace or probe, record that and stop. A cluster whose `sufficiency` is
   `insufficient` or `unknown` was not probed: probe the claim yourself first,
   and make no edit if your probe does not reproduce it. A finding from
   eval-transcript-review (`REVIEW-...`) is always `unknown`. A cluster whose `standing` is
   `contributing` or `unfalsified` (eval-diagnose Step 5) is not a root cause:
   `improve.py` skips it, and `R candidate` leaves out a target only it holds,
   unless `--target-ok <qid> --why "..."` (the eval-loop skill's
   `workflows/improve-quality.md`, step 2.1, has the one rule).
2. **Never accept your own edit.** You propose and verify; the acceptance check
   (the eval-loop skill) keeps or drops it. Writing the query you already know
   proves the fix is possible, not that the next blind agent will find it.

## Step 0: What the evidence entitles you to change

| Evidence | Edits permitted |
|---|---|
| Verified golden, or a user who states the answer | Any tier. Probes required. Check the golden first. |
| Wrong answer, then a corrected one the user accepted | Prefer docs over structure. The diff between attempts is the missing knowledge. |
| User accepted, later contradicted | Docs, labels, index only. No structural change. |
| Doubt only, or retrieval-only (no verdict) | Docs, labels, index only, and only where the transcript shows a concrete confusion. |
| Silence | **No edit.** |

A `package-skill` edit is at the docs tier: permitted wherever docs are, never on
silence. It is prompt text written next to the question it just failed, so it is
the easiest edit to overfit: the expert test in Step 1 applies word for word.

Do not edit for `BAD-GOLDEN` or `AMBIGUOUS-GOLDEN` (the conductor repairs or
holds the golden), or for an `agent-skill`, `retrieval` or `dataset` owner.

A question unstable across tries is a failure, and its finding names the half
that is flaky (eval-diagnose, "A question unstable across tries"):

- `UNSTABLE-ANSWER`: the tries gave different answers. Make one answer the
  model's: state the default, say which source answers, or say the term is
  not defined (the malloy-modeling skill's
  `reference/same-answer-every-time.md`).
- `UNSTABLE-JUDGE`: the same answer was not judged alike on every try (a
  verdict differs, or the judges were not sure). No model edit: the golden is
  repaired so its rubric says what counts, and a person signs that off.
- `UNSTABLE-EVIDENCE`: the judges of one try were shown another query's
  rows. No edit and no repair: the try is scored again.
- `UNSTABLE-UNSORTED`: diagnose both runs first; then one of the others above.
`agent-skill` is the shared skill, not in this repo: editing one package's copy
hides the gap from every other package.

## Step 1: What a correct answer may teach

Encode what a domain expert would volunteer unprompted: systems of record,
vocabulary to stored codes, what a metric means and at what grain, which
relationship is the real one. Per edit, ask: *would a domain expert have said
this with no question in front of them?* Reject:

- a field that hard-codes this question's filter and serves no other question;
- this question's text, qid, or expected numbers in a doc, comment or name;
- a join copied from a golden's query that you have not probed.

The golden is a hypothesis. The data is the verifier.

## Step 2: Probe receipts

Every structural claim needs a query you ran: join key, primary key, filter
value existence, snapshot assumption, value space, cardinality.

```malloy
run: t -> { aggregate: row_count is count(), distinct_keys is count(col) }
run: b -> { group_by: k; aggregate: n is count(); order_by: n desc; limit: 5 }
run: t -> { group_by: col; aggregate: n is count(); order_by: n desc; limit: 5 }
```

Run probes in Malloy against the raw tables (the truth package, or a bare
`connection.table()` source), never as SQL. In the second line, any `n` above 1
means `k` is not unique on `b`, so a `join_one` on it fans out. A false
`primary_key` compiles and silently corrupts every aggregate.

A package-skill edit makes no structural claim, so its `probes` can be short.
Still probe every number and every claim about what a measure counts before you
write it into a guide: nothing compiles a guide.

Compile-check the edit (scope `file` for an edit), then make the server read it
once and confirm it is not serving a stale model. A server that watches your
files recompiles a saved file by itself and builds its search index: do not
reload it as well, or a second build starts over the first. Reload only a
server that does not watch. A check at scope `append` can answer
403 `INHERITED_FILTER_UNVERIFIED` for a source imported from a file whose base
has a `where:`, while `/query` serves the same query: check again at scope
`file`, and say you did. Skill files are part of the package's content hash, so
a skill-only edit must move `sourceContentSha`; once it has moved, read the guide
back from the server.

This step needs a target you control: a local server, or a host that can run a
draft. If you arrived here against a published target, stop and say so; never
publish to score an edit.

Know which copy of the file the server reads. A reload of a copy that is not
your working tree succeeds and changes nothing. On open-source Publisher, a
package outside a watched environment is an immutable published version: a
reload answers `mode: unchanged`. Serve the model in watch mode
(`eval.py serve model --set <set> --watch-env <env> --reinit`, then
`improve.py --watch-mode`).

## Step 3: One smallest edit

Prefer edits that add no new sources: a new source competes for retrieval and
displaces answers that worked. One exception: when many questions must derive
the same concept (a `season` computed from a code), a dimension that names it
beats a doc telling every answerer how.

| Rank | Edit |
|---|---|
| 1 | Disambiguating doc on confusable siblings: "use X for …, Y when …" |
| 2 | Named dimension or measure in user vocabulary |
| 3 | Doc reword, rename, or `#(index)` annotation (on a dimension, on its own line) |
| 4 | Declared join on a *probed* key |
| 5 | A new source: last resort, at most one |

For a `package-skill` issue the ranking is the same: if the fact fits on one
entity's `#(doc)`, put it there instead.

### State the kind of your edit

Every edit states one kind: `describe`, `structure`, `define`, `curate` or
`index`. The eval-loop skill's `reference/framework.md`, "The kinds of edit",
says what each does and what each needs; that table is the rule, and this is
how you follow it.

- You state it: `R candidate --edit-kind <kind>` when you conduct with `R`,
  `editKind` in your reply when `improve.py` started you. A script never
  guesses it, and refuses an edit with none.
- A `define` edit adds business meaning: a definition, or which of several
  similar terms a plain word means. The loop cannot invent that. Name who or
  what says so (`--attested-by`, or `attestedBy`): a convention of the set by
  its id, or the person or the document. With no source, say why the edit
  should go ahead (`--why`, or `--kind-ok <issue> --why`): it is stored
  flagged, and the run's report names it for a person to confirm. A source
  that names nobody is refused. In an unattended run the source is a
  convention of the set, by its id, that the question's golden cites or that
  is of the term, and nothing else. There an edit of any kind that adds a
  field for a question with a term nobody defines, by its golden or its
  diagnosis, is held to the same: leave
  the term as it is, and the run proposes its definition at the end (below).
- A default among several defined terms goes in the field's `#(doc)` in the
  model, where every agent reads it, not only in a package guide. A script
  flags a define edit that changes no `.malloy` file.
- A `curate` edit takes a wrong route out of reach. "Always wrong" is a
  business claim, so say who says so in the candidate's note. The next
  section says when to make one and what to check.
- A field you add must be findable by the words people already search with.
  When a `define` or `structure` edit adds a field, describe it in those
  words: the searches the failing answers sent are in `R show` and in the
  diagnosis. `R measure` sends those searches to your edit before any
  answer is paid for, and stops when a field of the new route neither comes
  back nor is named in a description that does. A new field nobody searches
  for is never seen, whatever it defines.
  Check that the added words do not take another question's first hit.
- You make the edit. The scripts only check it afterwards.

### The curate edit: publish only what people should query

Make it when `R show` names the cause `copy_gives_another_answer`: a field
came back only on a copy of its source that gives another answer. The package publishes a source built on another published
source (a report's or a data app's `source: tiles is orders extend { ... }`),
search returns its copy of a field of `orders`, and the same query gives
another value there. A copy that gives the same value is no finding: it is
another way to answer the question, and one that finds no rows there is no
finding either. Read both values and both filters in the copy's note first.
The edit is an
`index.malloy` at the package root. That file is the package's published
surface: it imports the model files and exports the sources people should
query. `examples/feederwatch/index.malloy` is the worked example, with a
comment that says why:

```malloy
import "species.malloy"
import "sites.malloy"
import "feederwatch.malloy"

export { observations, checklists, species, sites }
```

A package that already has an `index.malloy` may still export a source built
on another one it exports, as this one does: `checklists` is a query over
`observations`, published on purpose for questions about whole checklists.
Leave it, unless people should not query that source: then the edit takes it
out of the `export`.

What it can break is in Publisher's `docs/discovery-and-access.md`. A
report's own source built on a published one still works. A plain model
file's source that is not exported answers 404, so a data app that queries
one needs it exported, or its queries moved to a published source. And the
package then answers a query only through `index.malloy`: sent to any other
model file, a query answers 404. So a data app's model path, a stored query
and a link all move to `index.malloy`, which is a cost for the package's
owner to accept. The routes of the set's goldens are sent there by the
script. After you
save and reload, a script checks four things: the whole package compiles, the
queries people really ran (the latency loop's `workload.jsonl`) still
compile in a model file the package still serves, every report still loads
its tiles, and every model file a data app under `public/` names is still
queryable. `eval-loop/scripts/edit_checks.py
--set <set>` runs the same checks by hand. A package that does not compile is
refused; each other failure asks for a reason. When the script cannot tell
which model files a data app queries, it says so: open the app, and give the
reason with `--why`. Check search after it as after any edit: with the copies
gone, another field can take a place a copy held, and one description
sentence may be needed in the same edit for the search rule to keep it.

### Four ways a doc edit backfires, each measured

1. **An emphatic claim next to an unsettled one.** A dimension doc saying "the
   metric is the same either way" was read as settling which metric, when the
   "there is no default, ask" note sat on the source. Put the caveat beside the
   claim, and say what the claim does **not** settle.
2. **Two docs disagreeing about a default.** Whichever the agent reads first
   wins (habit 8 of the malloy-modeling skill's
   `reference/same-answer-every-time.md`). Search for the old
   claim in what `get_context` returns, not only the file.
3. **An expression copied into its own documentation.** It goes stale silently.
   State the invariants instead, and name the view to reuse.
4. **A first-of-its-kind construct for a handful of cases** (a parameterized view
   in a package where no source takes a parameter). Generalize what exists.

What a good model does is in the malloy-modeling skill's
`reference/same-answer-every-time.md`; this step adds only what the loop measured.
A caveat ("pair with X") is retrieved, read and declined; a measure or a
`where:` that is already the safe scope is not. Doc
length trades against the entity's own rank. Keep a description edit to a few
words: a longer one can push other questions' fields down, and the search check
drops it. A field computed from another is searched with the first sentence of
that field's description, so words added there lift every field computed from
it too. Search drops common words such as "total", "count" and "number", so
they tell no two fields apart. A declared join is invisible to retrieval: put
the rule on the entities agents search for. Follow the
`malloy-gotchas-modeling` skill (installed for the improver).

### The fix for each cause of a search miss

`R show` lists every working question the first search did not find, with
the cause Diagnose named for each field it lacked and the trace row that shows
it (eval-diagnose, "The cause of a search miss"). Each cause has one generic
fix, a habit of the malloy-modeling skill's
`reference/same-answer-every-time.md`. Make that fix, in the kind of edit it
names:

| Cause | The fix (habit) | Kind of edit |
|---|---|---|
| `asked_other_kind` | The field of the kind people ask for: a measure for an aggregate they name, and keep the dimension (9) | structure |
| `never_asked` | A dimension that means the whole thing people name (10). Or name the second field in the first sentence of the description of the field they search for, which only an answer run tests | structure, or describe |
| `needs_absence` | A yes/no dimension for the match (11) | structure |
| `outside_data` | Say on the source which period and which things the data holds (12). The search check cannot see it: it is held for the answer phase | describe |
| `ranked_below_cut`, `no_trace` | The words people search with, in the first sentence (13); `#(index)` when a value names the field (5) | describe, or index |
| `not_indexed` | Say what the field is first, in a sentence with no rule word ("only", "never", "always", "must", "should", "do not", "exclude", "unless", "avoid", "instead of", "note that", "filter by"); put the rule second (13) | describe |
| `sibling_won` | Say on each of the two which rows it counts, or publish one (14). A joined field served only under its own source takes a dimension on the source people query | describe, curate, or structure |
| `copy_gives_another_answer` | The curate edit, above | curate |
| `value_not_returned` | `#(index)` on the readable name people say, when the model has one, beside the code (5). Check that the name selects the same rows as the code, that a search by the code still works, and that a name two things share does not silently pick one. The search check cannot keep it: it is held for the answer phase | index |
| `server_cut` | None: it is the search tool's. Report it with the trace row | none |

**The loop does not invent a business meaning.** A measure over a field the
model has, a dimension built from two fields it has, and a yes/no dimension
over a join it declares add no meaning: they are `structure` edits. A fix
that needs a meaning nobody wrote down (which codes count as a full species,
what "active" means) is a `define` edit: name who or what says so
(`--attested-by`), or leave the question and say why. When no edit of the
cause's kind can move a finding, do not force one: say so, and the search
phase ends with that reason.

### Propose a definition for a person

After its last decision a run asks one agent to propose what each term
nobody defined means (`R definitions`). You prove nothing right: a person
reads your entry in the pull request and approves it by merging, or drops
its commit. For each term in the request:

1. **Look for what the term means here**, strongest first: the package's
   documents and guides (`docs`), the queries people ran, given with the
   term (`query`), related fields of the model (`field`), and patterns in
   the data (`data`). A pattern shows what is in the data, not what the
   business means, so alone it is weak, and the pull request says so.
2. **Give each piece of evidence its place.** For a document: the file, and
   its words copied exactly. For a query: its `id`. For a field:
   `source.field`, and what its description says. For the data: the query
   you ran. A script drops evidence that is not where you say.
3. **With real evidence, define it.** `rule` says the rule in one or two
   plain sentences, `readings` lists what else the term could mean, and
   `edit` adds a dimension, a measure or a yes/no dimension to filter by,
   with a `#(doc)` that states the rule and uses the term's words. Only add
   to a model file: `old` is text the file has exactly once, and `new` is
   that text with your lines added. Add whole `dimension:` or `measure:`
   statements, between two statements of a source and never between a field
   and its description. Nothing else: a `where:`, a join or a filter on a
   field that exists changes numbers nobody will measure, and the script
   leaves the entry out. A filter inside your own measure is fine. When the
   term needs more than new fields, say so in `question` instead. Never add
   a view for one question.
   Compile the change first (`compile_model`).
4. **With none, ask.** Give `question`, what to ask a person, and the
   `readings` you see, with no `edit`. A question costs a person a minute;
   a made-up rule costs them their trust in the numbers.

Never state a figure as the answer to a question. An entry with a number or a
value of any golden is dropped, unless the package or a question already says
it: "90 days" stands when a guide says 90. The script compiles each
edit and searches for the term's words; one that fails, or whose field that
search does not return, is left out and listed with why.

### A speed edit (component `performance`)

An issue from a query replay (`SLOW-QUERY`, `HOT-SOURCE`, `TABLE-REFUSED`) is a
speed gap. Its edit adds a table that answers the issue's queries, or fixes the
refusal the build plan reported. Write it with the `malloy-materialization`
skill (in the `modeling` manifest group), which covers each annotation, chaining,
and the access-filter cases where no table may be added.

You write the annotation into the model yourself, then compile-check it
(`compile_model`) and load it without building (`eval.py simulate --candidate
<copy dir>`), and fix any error either reports. The acceptance check then
requires the targeted queries to be answered by your table.

Which annotation to write, for each `[performance] serving` mode, is one rule:
the eval-loop skill's `reference/latency-concepts.md`, "Which table to propose".
Read each query's `shape` (its path report: `groupedBy`, `filteredBy`,
`measures`) against it. In every mode: never `storage=`, never `#@ persist`
(retired: it fails the load; write `#(materialize)`), never `#@ preaggregate` (write `#(rollup)`). Improve mode and
`simulate --candidate` refuse an edit that adds one.

**Annotations first.** A change to the model's shape (a new, split or extracted
source, a restructured join, a moved field) is the last resort: propose it with
its diff, and make it only when the person approves that change by itself.

**A candidate's speed is a prediction until its table is built and replayed.**
Do not predict its savings yourself: the simulation does that, and says which
queries an option answers and what it should save (the eval-loop skill's
`reference/query-performance.md`, section 4b). Report which queries your edit
aims at.

`skipped` says why an existing table did not answer: `GRAIN_TOO_COARSE` names a
field the grain lacks, `MISSING_FIELD` a measure it does not store. Fix that
before adding another table.

Two differences from other edits:

1. **Propose it, then wait for the user.** A stored table costs storage and a
   rebuild on every refresh. Show the annotation, the issue's queries and their
   times, and the source's build cost from its materialization history, and edit
   only when they say yes. `TABLE-NOT-BUILT` and `LIVE-FALLBACK` need no edit
   (`improve.py` skips both): build and replay, or read the server's log for the
   failed read.
   When the prompt says nobody is here to ask (the routine's improve mode), make
   the edit: it is measured, left on a branch with its speedup and build cost in
   the commit message, and approved by whoever merges it.
2. **It changes no name and no doc.** A speed edit that also renames or
   redocuments something is two edits.

Its acceptance is a query replay, not an answer run (the eval-loop skill's
`reference/query-performance.md`).

### Read what was already tried, and keep the answer out of the edit

Your prompt carries the attempts already made on this set, from
`<set>/attempts.jsonl`: each edit, what became of it, and the rule it failed. Read them before Step 3.

- Do not make a dropped edit again, in any words. If the drop names a
  regression, your edit must be one that could not cause it. If you think the
  drop was noise, or something changed since (a repaired golden, a different
  base), say so in `disagreement`. The conductor decides whether to retry it
  (`improve.py --repeat-ok`, with that reason).
- A kept edit is already in the model. Build on it.

A script checks your diff when you finish, for two things. Either stops the
acceptance check until the conductor passes it with a written reason
(`--leak-ok <qid>` or `--repeat-ok <issue>`, with `--why`):

- **It states a case's answer.** A number in a line you added that matches a
  number some case accepts: three or more significant digits and at least 100
  (a year is not one), a decimal of three or more significant digits ("$48.23",
  "12.34%"), or a figure scaled by a suffix or word (489K, "1.23 million"). Or a
  golden query pasted whole. For a held-out case the report names no case and
  quotes only your line, and `--leak-ok` cannot pass it: take the figures out. A
  doc says what a field MEANS and how it is computed, never what it adds up to.
- **It is the same edit as a rejected attempt**, compared by the lines it adds
  and removes.

## Step 4: Check what your edit did to the golden

An edit that changes what a field *means* can silently invalidate goldens for
questions you were not working on: the stored value and the rubric keep the old
meaning, nothing fails, and the case scores wrong. Re-running the
`canonicalQuery` will not catch it, because it encodes the same old definition.
Example: fixing `lifetime_orders` from line items to distinct orders moved
`top_customer` (defined over it) from 108 customers to 87.

List **every entity whose meaning you changed** (a doc reword changes none).
Then, by loop:

**You conduct an optimize workflow** (the eval-loop skill's
`workflows/improve-quality.md`, run with `R`). Which goldens you may read is in
the eval-loop skill's `workflows/concepts.md`, "Who reads which golden". Do not
do steps 1 to 3 below. Instead:

- Put the list in the candidate's note (`<out>/notes/<candidate>.md`).
- Measure the candidate on every question (`R measure` with no `--select`), not
  on `focus`, which may not ask a question that reads the changed entity.
- Read what `R check` and `R decide` print. A question `R decide` holds for
  repair may have a golden that encodes the old meaning: start the repair agent
  for it (`concepts.md`, "When something is stuck"). A flip classed `golden_wrong`
  is a lead for the same check; diagnose's owner still decides.

**You were started by `improve.py`** (a plain local run). Your prompt names a
case file: the working cases whole, and the holdout and test cases as their
questions only. Read no other case file, and never the set's own folder. Search
it for each entity on your list: every case whose rubric,
`canonicalQuery` or stated value mentions one is in question. Report each as
`golden_suspect` with the entity and the case. Do not re-derive or repair the
golden yourself: deriving a golden is the Golden step's job (the eval-import
skill's `reference/deriving-a-golden.md`), and an improver that touches the golden
its edit is scored against removes the only independent check. `improve.py` runs
the set's golden verification after your edit, against the TRUTH package
(`--truth-publisher`), never the model you changed. A verifier that could not
run is a harness failure, never a suspect golden. A non-empty suspect list blocks
the acceptance check until the conductor settles each one.

## Step 5: Verify, report, hand off

Compile, let the server read the edit once (above), and run one trivial query
against each source you touched. Then
record the proposal (every proposal is recorded, kept or not):

- **An optimize workflow, run with `R`:** `R candidate` opened the candidate
  before you edited, with its kind (`improve-quality.md`, step 2.2), and
  `R decide` records what became of it. Write the report below in the candidate's note
  (`<out>/notes/<candidate>.md`). Never open a run's `events.jsonl`: it holds the
  judge's reasons, and the golden audit counts naming it as a golden read.
- **Started by `improve.py`:** end your reply with the report and the JSON object
  in `reference/output-contract.md`. `improve.py` writes the `candidate` event;
  do not append one yourself.
- **A plain local run by hand, no `improve.py`:** append a `candidate` event to
  the run's `events.jsonl` (shape in the eval-answer skill's
  `reference/ledger-schema-events.md`): files touched, a one-line diff summary
  per file, the issue_ids, probe receipts, and this report.

Then stop. The acceptance check (`R decide`, or the conductor's
`acceptance_check` event) keeps or reverts, and checkpoints only what it keeps.

```
COMPONENT / PRIMARY_CODE / OWNER
EVIDENCE:    class you worked from, and how it limited the edit
DISAGREEMENT: NONE, or anything in the diagnosis probing showed was wrong
DIAGNOSIS:   2-3 sentences, written before the edit
EDIT:        one line, or NONE with why
EXPERT-TEST: the business fact this encodes
PROBES:      each probe query and its result
GOLDEN-SUSPECT: NONE, or one line per case: qid, entity
```

`DISAGREEMENT` matters: an improver that cannot push back encodes its
instructions' mistakes. Report from the files on disk, not from memory.

## Related skills

- skill:eval-diagnose: the issue this requires.
- skill:eval-loop: the acceptance check, checkpoints, golden repair and hold.
- skill:eval-answer: the ledger shapes (`reference/ledger-schema.md`).
- The `malloy-gotchas-modeling` skill: mistakes an edit must not introduce.
