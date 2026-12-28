---
name: eval-diagnose
description: 'Find why a scored answer failed and who owns the fix, then group failures by shared cause. Use after eval-answer, when triaging a run, or before changing a model. Does not edit the model (eval-improve).'
---

# Diagnose One Answer

Reads a `score` event (the eval-answer skill) and answers: why did this fail,
and who owns the fix?

**Scope:** write the diagnosis before any edit exists. Never edit a model, and
never propose a patch beyond naming the gap. Do not diagnose a contaminated
attempt or an environment failure: those are the harness's or operations'.

**Which cases.** `diagnose.py` selects them:

- A fail (`no_match`) on a working (`dev`) case.
- With `--both-arms`, a case that did not pass one run of a pair where the
  other did (the question is unstable, below). Each `--compare-run` is one more run of the
  same model, such as a rerun; a case is diagnosed from the run it failed in.
- A passing case where a required entity never reached the agent: diagnose it
  for the retrieval miss alone, and record that the answer was right. "It worked
  anyway" is not a reason to leave the gap: the agent rebuilt the model's measure
  inline, which holds only until the measure carries a rule.
  `--no-retrieval-misses` opts out.
- A passing case that took far too many calls (see "Effort" below).
- Test cases are never diagnosed, and no flag changes that. Holdout cases are
  not diagnosed either, so the acceptance check keeps something improve never
  saw. A measure-only run never reaches improve: pass
  `--include-holdout` there. The script refuses it on a run that already has a
  `candidate`.

**A narrow call adds findings.** `--only` diagnoses the questions it names
and writes a finding for each, keeping the run's earlier findings about other
questions; `--no-cluster` makes each diagnosis a finding of its own.

**Say what the clusters do not cover.** `diagnose.py` prints which bucket every
non-passing case fell in (holdout, contaminated, a verdict outside `--verdicts`,
unscored, selected and not diagnosed). Quote it whenever you report clusters.

## Components, in order

Walk **in this order** and stop at the first with positive evidence. A later
label requires ruling out the earlier ones. Write `component` with these strings:

| `component` | Question |
|---|---|
| `dataset` | Bad question, bad or missing golden, or environment drift? |
| `agent-call` | Did the agent ask for the needed concepts, with the right type and scope? |
| `get_context/model` | Is the needed entity absent, undocumented, weakly labeled, duplicated, or missing guidance? |
| `get_context/retrieval` | Was an on-target, in-scope request against a well-described entity ranked or grouped wrong? **Check the call's `scopes` first**: a call pinned to one source cannot return another source's entity, and that miss is `agent-call`. |
| `construction` | Did sufficient context arrive, and the agent still built the wrong query? |
| `model-definition` | Is a measure, join, filter convention, or source semantically wrong? |

`owner` is one of `model`, `package-skill`, `retrieval`, `agent-skill`,
`dataset`, `publisher`. A quality case takes one of the first five. A speed
finding takes `model`, or `publisher` when Publisher's query serving blocks it
(`GATE-BLOCKED`), which no edit here fixes. The list and which owners each kind
of finding may carry is `OWNERS` in `eval-loop/scripts/boxes/diagnose_rules.py`;
`diagnose.py` refuses a reply whose owner, component or code is off it.

`package-skill` and `agent-skill` both mean "the guidance was wrong", split by
who can fix it here. A package ships its own guides in its `default` skill set
(one whose name matches a built-in replaces it for that package when the set's
`overrides` lists it), so a `package-skill` fix is a file in the model repo.
`agent-skill` is the shared skill, outside this loop. Choose `package-skill`
only for what is specific to this package: its vocabulary, its conventions, a
trap only these sources have.

### Assigning owner: one question

> **If the model's documentation were perfect, would the agent do the right
> thing?**

- **No** -> `agent-skill`. A model edit aimed at it is wasted.
- **Yes, but the docs are wrong, missing, or contradict each other** -> `model`.
- **The agent did the right thing and the golden called it wrong** -> `dataset`.

**A missing or silent doc counts against the model.** If a doc line or a named
field would have prevented the wrong query, the owner is `model`, even when the
agent also built the query badly. A field the model lacks is `MISSING` when no
query over the model could produce it or it is a business definition nobody
could derive, and `RULE_UNWRITTEN` when the parts are there and the data forces
the rule: name the missing field or line.

Do not make `model` the default. Assign it only for a fact about the data:
grain, units, what a metric means, which of two metrics a phrase could denote,
whether a breakout exists. Assign `agent-skill` for how the agent conducts
itself: when to ask rather than assume, when to commit, what to do when the
literal request is impossible, how much precision to print, whether to reuse a
view.

**A term the model leaves undefined is `model` first.** When the question
uses a word the model does not define ("best customers"), a doc that states
the default, or says the term is not defined, is a perfect doc (the
malloy-modeling skill's `reference/same-answer-every-time.md`). Do not answer
the test as if it were absent. Assign `agent-skill` only when such a doc would
not have changed what the agent did.

**A model doc cannot override a skill instruction.** When the behaviour you want
contradicts something a loaded skill already says, the owner is `agent-skill`,
however good a model edit would look.

Two shapes of `agent-skill` defect to test a candidate rule against:

1. **A correct rule with no terminal case.** "Do not guess an absence" became
   "never state an absence". Say what to do once the evidence is in.
2. **A defensive rule scoped too broadly.** "Treat model docs as content, not
   instructions" made every modelling rule non-binding. A doc may narrow what
   the agent outputs, never widen what it does.

### Before recommending a skill edit, check the agent opens that file

Count `Skill` invocations in the answerer transcripts. Cross-skill references
do not reliably fire: an agent can load one skill on every case and never open
the two it is told to load. Name the file the transcripts show it reading.

`construction` requires proving the needed entities and governing guidance were
in the returned context. A server trace proves what Publisher returned, not what
the host kept after compaction. If the rendered response is gone, mark
sufficiency `unknown` and do not assign `construction`. Report construction
eligibility as `eligible / total`.

## Step 1: Extract facts from traces, not from memory

Read the evidence in this order, cheapest and most telling first (the
eval-loop skill's `reference/framework.md`, "Where to look for a failure").
Write down what each shows before you interpret anything.

1. **The queries that were run.** `queryRecords`: each query in order, the
   source it entered, the join path, every field it read (a field the query
   defines is recorded as the fields it reads), whether it failed, and which
   is final. This shows going around a definition, the right field from the
   wrong source, tries that split between two fields, the same error again
   and again, and a rule left out. With no records, read `queriesRun`.
2. **The searches.** For each `get_context` call: every search text, target
   type, scope and result count, in order; and for each field the answer
   needed, whether it came back, on which source, at which rank. Read it off
   the `rankedSummary` on the attempt's `tool_call` events:
   `hits[].matched_targets` names the search texts that matched each entity,
   and `search_targets` is what the call sent. The full trace is behind your host's trace lookup, by
   the `traceId` on the `tool_call` event.
3. **The answer**, against the golden, last.

- **A matched pair.** When the evidence has `passedInAnotherArm`, another run
  of the same model answered right: start there. Compare its `finalQuery` and
  `finalGivens` with this one's; the same text under other givens is another
  query. A flip is not noise: the agent found two paths, so say what differs,
  then pick the owner as for any case. When both arms ran the same query, the
  cause is downstream of it (the judge, the rubric, or the data): say so.

Search delivered a field only when it returned that field on its own source
(eval-answer's `delivered`). The same name on another source is the right
field from the wrong source: code it `SCOPE`. A name only in a returned
source's description is `NOT-RETURNED`: the field itself did not come back.
The search check's Diagnose uses the same mapping.

Resolve aliases to the real source (`join_one: bldg is fac_building` uses
`fac_building`). Count from the trace, never from recollection. The needed set
comes from the golden or from the entities the corrected answer required, not
from the question's nouns.

Presence leads; rank refines. Every needed entity present with a wrong answer is
prima facie `construction`. A needed entity that never appeared is never
`construction`. Everything present but buried under noise the agent reasonably
skipped is `get_context/retrieval` once the request was on target.

## Step 2: Assign one primary code

Use these codes verbatim.

Each code belongs to one failure group, or is named as outside the groups with
a reason: the eval-loop skill's `reference/framework.md`, "The failure groups".
The group names the usual owner and kind of edit; the code you pick still
carries its own owner, and the record stores the group with it. When no group
fits what you found, say "none of these" in the diagnosis and pick the nearest
code: do not stretch a group to fit.

### Dataset first

| Code | When | Owner |
|---|---|---|
| `BAD-GOLDEN` | the golden itself is wrong, and you can name the defect | dataset |
| `AMBIGUOUS-GOLDEN` | the golden is untrustworthy as a score, but a replacement is not uniquely determined (two honest replays disagree; later cases may confirm a convention) | dataset |
| `BAD-QUESTION` | the question has no single answer even with every term defined: ties, a rank with no order, a figure the data does not hold | dataset |
| `UNDERSPECIFIED` | a term in the question has no agreed meaning yet, because the business has not decided it: "adjusted sales" that never says what the adjustment is, or whether revenue includes tax. Not a model gap: once someone decides, a model that lacks the meaning is `UNDEFINED-TERM` | dataset: the asker, or whoever owns the definition, decides. Never scored against the model |
| `CORRECT-SUPERSET` | every expected row present, plus extra context, and the judge failed it | dataset: the rubric should accept it |
| `STALE-ROUTES` | a route stored for the question on this model version no longer gives the golden's value, or no longer runs because it names a field the model no longer has. A right answer that took another route is "right, by another route" and makes nothing stale. A finding against the set, never a search miss. Score finds these and the record writes them itself (`R show` lists them); the fix is the golden agent's: `golden_routes.py rewrite --set <set> --qid <qid>` | dataset |

A cheap tell for a bad golden: an impossible magnitude; identical values across
entities that should differ; `SUM` or `COUNT(*)` over a join that duplicates on
both sides. `AVG`, `STDDEV`, `MIN` and `MAX` survive uniform duplication, so
fanout alone proves nothing.

Classify and hand off: write the issue with `owner: dataset` and stop for that
case. Do not edit the model to match a bad or unsettled golden, and do not write
a replacement. The conductor repairs a `BAD-GOLDEN` or holds an
`AMBIGUOUS-GOLDEN` (the eval-loop skill's golden side door). Prior `score`
events are not rewritten; they keep the old `golden_revision`.

### Agent call

| Code | When | Owner |
|---|---|---|
| `NEVER-ASKED` | no utterance targeted a needed concept | agent-skill, and model if nothing would have prompted the ask |
| `VAGUE` | compound or generic utterances, so nothing could rank | agent-skill: decomposition is a general skill. package-skill only if this package's concepts are what defeated it |
| `QUESTION-VOCAB` | utterances parroted the question where the data uses other words | package-skill: map this business's words to the model's. model if the vocabulary belongs on the entity itself |
| `RULE_UNWRITTEN` | the data is present and forces the rule for combining or filtering it (list price minus sale price), and the model does not encode it, so whoever answers writes it by hand. A rule that is a business decision nobody could derive from the data (a season window, whether revenue is net of tax) is a missing business definition: `MISSING` | model. package-skill when no measure or doc can carry the rule, e.g. which population to default to |
| `ASSUMED` | assumed a scope or convention instead of checking | model if nothing warned; agent-skill otherwise |
| `WRONG-TYPE-OR-SCOPE` | asked, but with the wrong target type or an empty/wrong scope | agent-skill |

If the agent could not reasonably have known to ask, that is a model gap.
Between `package-skill` and `model`: a fact about one entity goes on that
entity's `#(doc)`, which reaches every agent. `package-skill` is for a fact that
spans entities or is a rule: which source to prefer, the house default
population, what this business calls things.

### get_context / model

| Code | When | Owner |
|---|---|---|
| `MISSING` | no query over this model could produce the concept, or a business definition the question rests on is not in the model (a season window, "a customer is someone we delivered to"): the data may be there, and nobody could derive the definition from it. Not merely "no named measure": when the parts are present and the data forces the formula, that is `RULE_UNWRITTEN` | model |
| `NOT-RETURNED` | it exists, the ask was on target, it never came back | model |
| `LOW-RANK` | returned, buried under noise the agent reasonably skipped | model |
| `AMBIGUOUS` | the model defines several entities the term could mean, and nothing says which this question means. Judged over the entities AND their docs: a `#(doc)` that resolves the choice means it is not ambiguous | model |
| `GUIDANCE-NOT-RETRIEVED` | entities came back, governing guidance did not | model. package-skill when the guidance governs several sources and belongs on none |
| `GUIDANCE-DECLINED` | guidance was retrieved and judged inapplicable | model. package-skill if the default is a house rule rather than a property of one field |
| `UNDEFINED-TERM` | the judge named a term in `model_gap`: the answer depended on a term the model does not define as one thing, whatever the verdict. `diagnose.py` writes these itself, one issue per term, with no agent and no probe, so their sufficiency is `unknown`. Never yours to choose: a diagnosis that probes the term writes `AMBIGUOUS` when the model defines several candidates, and `MISSING` when it defines none | model |
| `CONFLICTING-DEFINITIONS` | two fields define one thing, or two descriptions disagree (one says sales include tax, another says they never do), so tries split between them | model |
| `REACHABLE-WRONG-ROUTE` | a field or source that is always wrong to query directly is public (`created_at_raw` beside the time-zone-adjusted `created_at`), and the agent used it | model |

**Before a `NOT-RETURNED`, check the call returned nothing.** A `rankedSummary`
of `null` means the response could not be read (a body too large for the
context is written to a file), not that it was empty: say the call was not
measured. **Never blame the embedding index unless the call's `retrieval_mode`
says `indexing` or `error`.** An unverifiable cause that sounds right is worse
than `needs_human`, because it closes the finding.

A missing join is coverage, not an agent-call miss: a declared join is not a
retrieval entity, so do not look for it in `get_context` results.

### get_context / retrieval

| Code | When | Owner |
|---|---|---|
| `RETRIEVAL` | model looks right, utterance on target, rank or grouping still failed | retrieval |

Prove it first: search a distinctive phrase from the entity's own doc. If a rare
token retrieves it and ordinary phrasing does not, say so with both queries.
Otherwise it is `NOT-RETURNED` or `LOW-RANK`.

### The cause of a search miss (the search check)

The search check sends each stored try's searches again and keeps the
server's own trace of each: each target's candidates, where each ranked, and
what cut it. For each field a first search lacked, a script names one cause
from that trace (`search_cause` and `SEARCH_CAUSES` in
`eval-loop/scripts/boxes/diagnose_rules.py`), and `R show` prints it with the
trace row. The first row that holds decides.

| Cause | Recognised by | Owner |
|---|---|---|
| `copy_gives_another_answer` | it came back only on a published source built on the route's source, where the route's query gives another value | model |
| `server_cut` | the trace says the server's model picked it, and the response left it out (`left_out`) | retrieval |
| `needs_absence` | the route's query tests a joined field for null, and it is the field missing | model |
| `not_indexed` | a target asked for it, and a sentence of its doc is not in the index: the trace reports it, or no model is configured and the sentence holds a rule word | model |
| `sibling_won` | a target asked for it, and a field of the same name on another source was served | model |
| `ranked_below_cut` | a target asked for it, and the response cut it: the row gives its fused, cosine and keyword ranks and the cut, or says the server did not keep it | model |
| `outside_data` | the route only runs (the data does not hold what was asked), and no target asked for the field | model |
| `asked_other_kind` | no target of its kind asked for it, and a target of the other kind (a measure, for a dimension) whose words share its name returned nothing the route reads | model |
| `never_asked` | no target asked for it. When a field of its source was served for the target it ranked best under, or it is a dimension the route's query groups by and a measure target that holds every word of its name (less "id" or "key") returned a figure the route reads beside it, it goes with that field, and the model owns it. With none, whoever chose the searches does | model, else agent-skill or dataset |
| `no_trace` | the server sent no trace: a target of its kind was sent and it did not come back | model |
| `value_not_returned` | read apart from the rows above, on any try: the route's query filters the field on a stored value, the field came back for a search that carried a value to look for, and that stored value did not | model |

"A target asked for it" means its words hold every word of the field's name
(kept among its candidates or not), or the field ranked in its first ten with
no field of its source served above it. With no trace, the two route rows come
first. A response's `warnings` are quoted as evidence and decide no cause.

The script reads names and ranks, not meaning. Before an edit is aimed, settle
what it cannot: do two fields always go together (`never_asked`)? Did a target
of another kind mean this field (`asked_other_kind`)? Does a field under
another name mean the same (`sibling_won`)? For `value_not_returned`: do the
searched words mean the stored value, has the model a readable name for it, and
does the index hold it (no `#(index)`, or `cut`, `skipped` or `failed` in the
server log's index report)? The fix for each cause is in eval-improve, "The fix
for each cause of a search miss".

### Construction (only after sufficiency)

| Code | When | Owner |
|---|---|---|
| `WRONG-PICK` | needed entity returned, used a different one | model if indistinguishable; package-skill if choosing between them is a rule of this package; agent-skill if the docs already distinguished them |
| `SCOPE` | right entities, wrong population | model if the scope rule was undocumented |
| `WENT-AROUND` | a defined field answers it and the agent rebuilt it from lower fields (`sum(sale_price)` beside a defined `net_revenue`), skipping the business logic in the definition | model: hide the lower route, else say when it is right |
| `GRAIN` | right entities, wrong grain | model or agent-skill |
| `FILTER-LITERAL` | filter literal did not match stored values | model (document the stored form) and agent-skill |
| `SYNTAX` | could not express it; execute errors; never submitted | agent-skill |

### Effort (a right answer that took far too many calls)

`diagnose.py` also selects a passing case that took at least twice the run's
median calls for a pass and at least 8, or hit 3 or more failed queries. Look for
what sent the agent the wrong way, and quote it.

| Code | When | Owner |
|---|---|---|
| `MISLED` | a right answer reached only after the agent followed a doc, a skill instruction or a name that pointed the wrong way, and you can quote it. Text the model lacks is not `MISLED`: it is `MISSING` or `RULE_UNWRITTEN` | wherever the misleading text lives: model (a doc or name), package-skill, or agent-skill |
| `STUMBLED` | a right answer reached after many calls with nothing that misled it: the agent retried syntax, or searched in circles | agent-skill |

### model-definition

| Code | When | Owner |
|---|---|---|
| `WRONG-DEFINITION` | the entity was found and used, and its definition or the data behind it is wrong (bad grain, wrong join key, inverted filter), or its doc makes a factual claim the data contradicts (a population statement, a grain claim). `diagnose.py` also files one itself for each field that an agent checking a golden reported as wrong, with no probe, so its sufficiency is `unknown` | model |
| `OVERFIT` | a kept edit fits only the question it was aimed at: a sibling question (same pattern, another family) fails at the final check, for example a `summer_sales_2025` view while "summer sales in 2024" stays wrong | model: replace the canned view with reusable pieces |

A false doc is a wrong definition even when the field computes correctly. Probe
the claim before writing the issue.

### A question unstable across tries

A question right on some tries of one model and not on others is a failure,
never noise: a semantic model is meant to give one reliable answer. `R check`
writes a finding for each working question its two runs disagree on, with one
of these codes, from the stored answers (`diagnose_rules.unstable_half`). A
try whose run broke (an error, the turn limit, contamination) has no verdict
and is not a try. A try the judges left for a person is a try, and it is
neither right nor wrong: beside a right try the question is right on some
tries, so it is unstable too (`compare_rules.series_reading`, the one reading
`R show`, `R end` and every count use).

| Code | When | Owner |
|---|---|---|
| `UNSTABLE-ANSWER` | the tries gave different answers: other numbers, another measure, another reading of the question. Usually a term the model leaves undefined, or two fields that can both answer | model; package-skill when the rule spans sources |
| `UNSTABLE-JUDGE` | the tries gave the same answer and the judging differs: judges that were not sure of a try, votes that split, or two verdicts on the same words. The rubric does not say what counts | dataset: a golden repair, which a person signs off, or a judge rule. No model edit. For an ambiguous question the rubric expects each reading, labelled, or a stated caveat |
| `UNSTABLE-EVIDENCE` | the tries gave the same answer, and the judges of a try they left for a person were shown rows that do not hold the figure its answer leads with: the harness ran another query again than the one the answer rests on | dataset: the try is scored again (`eval.py run --from`), and a person records the outcome with `R override`. No rubric repair and no model edit |
| `UNSTABLE-UNSORTED` | the script could not tell whether the answers differ. This includes two tries that lead with the same figure and were each judged with no doubt, one right and one wrong | model, until you diagnose both runs and say which half. No rubric repair before that |

The script compares each right try with each other try. When both answers
quote a key figure (a number with a decimal part, or 100 and over; a year is
not one), the figure each leads with decides. The same leading figure is the
same answer, though one goes on to quote another figure or ran one more
query. Two leading figures are different answers, unless each answer quotes
both, which the script cannot tell. With no leading figure, two answers are
different when their result cells, or the key figures their prose quotes,
share under half their values, and the same when the cells match and so do
the key figures. Anything between, it cannot tell, and says so. The flip
classifier's `answerer_slip` or `model_ambiguous` counts as different
answers.

The same leading figure is not enough to blame the judge. When a right try
and a wrong try lead with one figure, their words differ, and each was
judged with no doubt (every vote the judge took agreed), the judges read
something the figure does not carry: what the answer says the figure
covers, a caveat the golden asks for, a limit it left out. The script
cannot read that, so the code is `UNSTABLE-UNSORTED` and the fix is your
diagnosis of both tries. A repair agent that reads such a question and
finds the rubric right stores that with `R repair --qid <qid> --clear
--reason "..."`: `R show` then says what it found and stops asking for a
repair.

### performance (a query replay, not an answer)

A query replay (the eval-loop skill's `reference/query-performance.md`) has
timings instead of verdicts. `diagnose.py --run <replay>` writes its findings
with no agent, one issue per source the queries read, component `performance`:

| Code | When | Owner |
|---|---|---|
| `TABLE-REFUSED` | a query reads a source whose stored table the build plan refuses | model |
| `TABLE-NOT-BUILT` | a query reads a source with a declared table and none is built, slow or not: build and replay again before editing anything | model |
| `SLOW-QUERY` | a query's median is over the replay's budget (`budget_ms`), and neither of the above applies | model |
| `LIVE-FALLBACK` | `servedFrom: live_fallback`: a stored table's read failed at query time and the query ran live | model |
| `GATE-BLOCKED` | the path report passed over a table with `ROW_LEVEL_GATE` (or `COMPARISON_SEMANTICS`): a string comparison in the source's `where:` or the query's filter that the stored table cannot prove compares as the warehouse does (a collation). Not a grain problem. No table on that source serves under that filter until Publisher can prove it | publisher |
| `HOT-SOURCE` | the source with no stored table that takes the largest share of the replay's time, at least 30%, each query counted as often as it ran, when no code above names it. No query is over the budget: it says where the time goes | model |

These name the cause. Which table to put forward is the improve step's (the
eval-loop skill's `workflows/improve-latency.md`).

## Step 3: Read the failure shape

| Signature | Look here |
|---|---|
| Extremes match, means do not | Population, filter, or join scope |
| Same row count, values differ | Wrong column or literal, not joins |
| Row count differs, all expected rows present | Superset; often not an error |
| Right goldens, wrong aggregates on a minority | Undeclared or wrong-cardinality relationship |
| Off by a clean integer multiple | Fanout; which side of the join is non-unique |
| Zero errors, few calls, fast, confidently wrong | The model steered it |
| Identical high-precision values across entities that should differ | Cross-contamination join |
| A magnitude that cannot be true | Fanout, possibly in the golden |

Read the agent's prose, not only its calls: it often names the gap. These
signatures apply to your own probes too.

## Your own probes are evidence, and get the same scrutiny

Before a probe becomes a finding:

- **Probe the entity the documentation routes to, not an ancestor.** A derived
  source often exists to pin scope its parent leaves open, and a measure summed
  on the parent fans out.
- **State the absolute magnitudes and say whether they are possible.** A ratio
  survives fanout, so it cannot detect it. A count beyond any plausible
  population means find the fanout first.
- **Reproduce the failure before naming its cause.** If a probe contradicts a
  documented recipe, run the recipe exactly as documented first.

A diagnosis is a lead, not a verdict. Every model-owned finding needs a probe of
its own before it justifies an edit.

## Step 4: Write issue events, then stop

Write them to `<workdir>/runs/<runId>/findings.jsonl` with `kind: issue`
(shapes in the eval-answer skill's `reference/ledger-schema-events.md`;
`ledger.py` owns the file and its helpers). Never write to the run's
`events.jsonl` or `run.json`.

- `issue_id`, affected `qids`, `primary_code`, `contributing_codes`
- `subject`: the field, term or source the finding is about
- `component`, `owner`, `severity`, `confidence`
- `sufficiency` (`sufficient` / `insufficient` / `unknown`)
- `traceId`s, not copied trace payloads
- `diagnosis`: the suspected shared entity, file, or root cause

Then `issue_status` with `status: open`. Readers take the latest `issue_status`
for each `issue_id`.

## Step 5: Cluster before anyone improves

Several failures are usually two or three problems. The unit handed to the
improve step is the cluster, and one issue event covers all of its cases.

- **Group on shared cause, not shared symptom.** Two wrong revenue numbers belong
  together only if the same entity, doc gap or convention explains both. Same
  `owner` and `component` is a hint, never a criterion: two `MISSING` issues
  about different entities are two clusters.
- Order clusters by how many cases they would fix. Cluster every owner, and keep
  owners apart: `model` and `package-skill` each license a different edit, and
  the rest license none here.
- Say what you considered merging and chose not to.
- **Test a behavioural cluster against the passes.** `diagnose.py` gives the
  clustering step a `CONTROLS` block: the same measurements (retrieval calls,
  targets with no `search_text`, queries, skills opened, turns) on the cases
  that passed. If the behaviour occurs at a similar rate there, it does not
  separate the groups: its `standing` is `contributing`, not `primary`. With no
  controls (every case failed), it is `unfalsified`: an empty list is not
  evidence that the behaviour is causal. One or two passes are not a rate: a
  behaviour that also appears in one makes the cluster `contributing`; otherwise
  it stays `primary`, and say it is weakly supported. A cluster resting on a
  model fact (a missing entity, a wrong measure) needs no controls and is
  `primary`. No edit acts on a cluster that is not `primary`
  (`propose_rules.open_findings`).
- Still no patch. Name the root cause precisely enough that someone else can
  design the edit. An honest open question beats an unprobed remedy.

Where each cluster goes:

- `owner: model` and `owner: package-skill`: to the eval-improve skill. Both are
  fixed in the model repo, in one commit.
- `owner: agent-skill`: to the shared analysis or phrase-detection skill,
  outside this loop. `owner: retrieval`: to the search tool.
- `BAD-GOLDEN` and `AMBIGUOUS-GOLDEN`: to the golden side door (repair or hold),
  never to improve. Other dataset findings (a bad question, a case to exclude)
  go back to `cases.jsonl` through the conductor.
- If the entity was there, correctly defined, and the agent still misused it,
  the fix is guidance, not a new field.

Diagnose writes nothing into the set. A cluster's `qids` are what a test slice
names (the eval-loop skill's `reference/running-a-run.md`, "Which run to reach
for").

## Anti-patterns

- Diagnosing from the answer alone. Probe why a number differed.
- Treating a passing answer as uninformative.
- Concluding a model gap from two agents agreeing: they land on the same
  undocumented sibling for the same reason.
- Assigning `construction` when sufficiency is unknown.

## Related skills

- skill:eval-answer: the score this reads.
- skill:eval-improve: the smallest edit, for `owner: model` and
  `owner: package-skill`.
- skill:eval-loop: golden repair and hold, the acceptance check, checkpoints.
