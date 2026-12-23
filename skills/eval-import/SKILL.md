---
name: eval-import
description: 'Turn a list of questions in any shape (JSONL, CSV, a spreadsheet, a doc, production logs) into an eval set, sorted by what came with each question, sealed so a later edit shows. Never marks a golden that holds a value verified, or invents a question. Use when questions arrive from outside.'
---

# Import questions into an eval set

This turns questions, in whatever shape they arrived, into `evals/<set>/`,
ready for a run, and records what each golden is worth.

**Scope:** cases only. This never answers a question, scores an answer, or
edits a model. It is the scrape step of the eval-loop skill.

The file shapes are defined in the eval-answer skill's
`reference/ledger-schema.md`. `reference/case-format.md` covers what is specific
to an import: how an arriving item's fields map, and the four file formats.

## Where the set goes

- **In the same git repository as the model it evaluates**, so one commit pins
  the model and the goldens together.
- **Never inside the package directory.** A published version's `contentHash`
  covers everything in it, so a golden fix would force a new package version,
  and anyone who can read the version could read the goldens.

So the set is a sibling of the package: `ecommerce/` under test gets
`evals/ecommerce-questions/` beside it (`examples/storefront-evals/` is a worked
one). Runs live in the set's workdir, outside git.

## Step 1: keep the file as it arrived

Copy it byte for byte into `evals/<set>/as-received/`, and never edit that copy,
not even a typo. A later dispute about a golden starts by checking the question
against this file (the eval-loop skill's `reference/auditing-a-golden.md`).

If the source cannot be committed (it holds names, addresses, internal URLs or
row values), record in `set.json` where the original lives and its hash, say
under `sourceNote` that the copy is withheld and why, and tell the user that
nobody without the original can check it. Do not redact silently.

## Step 2: classify each item by what arrived WITH the question

You write `cases.jsonl` and `set.json` yourself, by reading the file as it
arrived. No script converts a shape: telling a number from a criterion is
judgement. `scripts/import_cases.py` (step 7) checks what you wrote and seals it.

| what arrived | write | scorable on day one |
|---|---|---|
| the question only | a case with **no `golden`** | no. A run does not answer it until it has a golden (it is counted as not scorable); derive one (below) |
| question + their query + a number | `golden.value`, their query as `canonicalQuery`, `verifiedBy: authored_query`, `status: provisional` | after step 3 agrees |
| question + a number, no query | `golden.value`, `status: provisional`, no `verifiedBy` | no. Somebody typed a number |
| question + prose criteria | see step 4 | depends on what the criterion is |

**No golden holding a value imports as `verified`.** A provisional golden is not
scored. `verify_goldens.py --set <set> --promote` is the way out: an agent that
did not write the golden checks it. Tell the user that command, and that it is
one paid call for each golden, when you hand over provisional goldens, because
until it runs the set scores nothing. What "verified" takes depends on who has the authority over the
answer, and is in `reference/deriving-a-golden.md`, with the authority, the
definitions and the rubric's parts every golden states. Never guess an
authority or an attestation: leave it in `toSupply` for a person. The statuses
are listed in the eval-loop skill's `reference/set-states.md`.

Two goldens hold no value and import `verified` with
`verifiedBy: authored_criteria`, scored at once, as long as `golden.rubric` says
what a passing answer says: prose criteria (`kind: criteria`, step 4), and a case
whose answer is that the data is not there (`kind: unanswerable`), where the pass
is a refusal that names what is missing. Watch for the second kind: a criterion
reading "a refusal that names the missing data" is the whole golden, not a
rubric clause on a case with a value.

**A question with no golden is a case, not a reject.** Keep it. A run counts it
as not scorable (`--include-unscorable` answers it anyway and scores nothing),
and the set is where its golden gets derived.

### Deriving a golden yourself, when nothing arrived with the question

Follow `reference/deriving-a-golden.md`.

### Proposing search targets

When you derive `expectedEntities`, also write the searches that find them, as
`searchTargets` (shape in the eval-answer skill's `reference/ledger-schema.md`).
The golden says what the answer needs; the targets say how a good agent breaks
the question into `get_context` calls. With both, a run reports whether the
agent asked for the right things apart from whether search returned them.

- **One target per concept the question names**: `target_type`, `search_text`
  in the question's words rather than the field's name, and `example_values`
  only where a value is part of the question (`"Cancelled"`).
- **Give each target the entities IT should return**, not the whole case's
  list. A `dimension` target keyed to a measure can never be satisfied
  (`target_type` is a hard filter), and `import_cases.py` refuses it. Use a
  `requiredAnyOf` group where the model offers two routes.
- **No target for a concept the answer does not need.** An extra target scores
  every agent that skipped it as a decomposition miss.

**From real traffic.** `targets_from_run.py --run <run> --set <set>` prints the
searches a real agent sent, per case, and `--write` copies them onto cases that
have none (the request to hold fixed while retrieval changes: the eval-loop
skill's `reference/retrieval-replay.md`). They are what one agent asked, not
what a good agent asks, so they carry no golden: give each one its entities as above before
the replay scores it.

Then check both halves against the served model:

```
python3 check_findable.py --set <set> --publisher <rest>
```

It checks every target's ids against the compiled model and sends each target as
written. Against a hosted server, pass `--mcp-url` and
`--mcp-header 'Authorization: Bearer <token>'` instead of `--publisher`: the ids
are checked against the served catalog, and each miss says which step of search
lost it when the reply carries a trace. A target whose own search does not return its golden is a finding: fix
the wording or the model's docs before any run is scored against it.

## Step 3: run their query, if they gave one

Run it at import with `execute_query` against the model under test, and compare
with the number they stated:

- **It returns their number.** `verifiedBy: authored_query`, still
  `status: provisional`. It proves the number came from that query, not that the
  query is right: a model bug would certify its own golden.
- **It returns a different number.** A finding. Record BOTH numbers on the case
  and leave it provisional. Do not adopt either: which one is wrong decides who
  owns the fix.
- **It does not compile.** A finding: their query names entities this model
  version lacks. Record the error.

Never repair their query to make it run.

## Step 4: prose criteria are two different things

Per criterion, ask: **can you write a query whose result settles it?**

**If yes, it is a value in disguise** ("about 4.2M", "the top category is
Denim", "twelve rows"). Write it as `golden.rubric`, derive the value, and the
case stays provisional and unscored until then. Grading it as prose lets an
unverified number pass.

**If no, it is a judgement about the answer's shape** ("must break the total
out by region", "must not use list price"). Write `kind: criteria` with no
`value`, the criteria as `golden.rubric`, `verifiedBy: authored_criteria`. Use
`golden.mustState` and `golden.mustNotUse` where a criterion fits those fields
exactly (`reference/case-format.md`). These score on day one.

A mixed criterion (a number and a shape) is split: the number half goes
provisional, the shape half scores. Where you cannot decide, mark the case and
report it to its author. It waits in the eval-loop skill's
`reference/golden-side-door.md`.

### Four rules for writing the rubric itself

How to write a rubric the judge can apply is in the eval-judge skill's
`reference/writing-rubrics.md`. Four rules apply at import:

1. **The golden rows are the figures; the rubric's prose is a gloss.** Say how to
   derive a figure, not what it equalled: rows get re-derived and prose goes
   stale. `verify_goldens.py` check 2 reports a quoted figure absent from the
   rows, but it misses a bare three-digit number, so the rule is yours.
2. **Do not assert the model's current behaviour** ("this view returns zero
   rows"). Write the requirement, not the defect.
3. **When a question admits two honest populations, accept either and require
   the answer to name which.**
4. **If the rubric accepts an alternative, the entity list must too.** Use a
   `requiredAnyOf` group, or an answer the judge passes loses recall.
   `verify_goldens.py` flags a mismatch it can see, but not every phrasing.

**A note on what the author found hard is not a requirement.** Turn it into a
rubric clause only where it constrains the answer to the question as asked.

## Step 5: never change a question, and seal it

The question is what a person asked. Do not fix a typo, normalize casing, expand
an abbreviation or sharpen a vague phrase: vagueness is often what the case
tests.

At conversion, `scripts/import_cases.py --stamp` writes `questionSha`, the
SHA-256 of the exact question text, and refuses to overwrite a stamp that
exists. `verify_goldens.py` compares it on every audit, so an edited question
shows as a mismatch.

A question changes only when it is wrong (it names a field, period or entity the
data does not hold, or says something false). Then `R repair --question` rewords
it (the eval-loop skill's `reference/repair-agent.md`): same `qid`, new seal,
the old one recorded, and the question set aside in any comparison with a run on
the old wording. A question that reads two ways is never reworded.

**When the author sends new wording, it is the same question, revised.** Keep
the qid. Copy their amended request into `as-received/` as a new file, as it
arrived, put their new text in the case's `question`, and run
`scripts/import_cases.py --set evals/<set> --amend <qid>`. The new wording must
be a whole line of that file (spaces at either end aside), and the file must
not be the one holding the old wording or any other case's question: part of a
line, the file the case was imported from, or another case's source proves
nothing. It bumps `caseRevision`, records the old
seal under `amendment`, re-seals, and puts every verified golden, and every
golden that holds a value, back to `provisional`, because it answered the old
wording. Never give an amended
question a new qid: its history splits in two.

## Step 6: freeze the split

Give every case its `split` at import, before any run: a split chosen after the
first failures is not a holdout. How to choose it (groups, sizes, families,
what may move later) and the set audit are in the eval-loop skill's
`reference/sizing-a-set.md`. Run
`python3 skills/eval-loop/scripts/set_audit.py --set <set>` and fix what it
names. Prefer variety (grain, source, filter shape, phrasing) over volume.

## Step 7: validate, and report what the set is worth

```
python3 scripts/import_cases.py --set evals/<set> --stamp
```

It checks the required fields, unique `qid`s, a `split` on every case, an
allowed golden status, that nothing claims `verified` without the evidence, that
no question drifted from its stamp, and each golden's shape (its authority, its
definitions against set.json's `conventions`, its rubric's parts); it lists what
is still to supply, and `--stamp` writes each convention's questions. Exit 0
clean, 1 with a finding, 2 on a usage error. A set written before goldens stated
an authority: run `scripts/convert_set.py --set evals/<set> --write` first.

Then tell the user what arrived, in these terms:

```
47 cases from 50 lines
  12 scorable now
  29 provisional (21 with their query, 5 a number alone, 3 nothing to compare yet)
  6 no golden (question only)
```

Say the scorable count, not only the case count: 12 is what a first run can
score. Say what turns the provisional ones scorable:
`verify_goldens.py --set <set> --promote`. No truth package is needed; with one
(`init_truth_package.py`), raw data checks the values too. The three provisional buckets are different work: "with
their query" needs that command, "a number alone" a derivation, and "nothing to
compare yet" a golden nobody has derived. 47 from 50 means three lines did not
parse; the findings say which.

## Never

- invent a question, a number or a criterion;
- edit a question, even to fix a typo;
- mark a golden that holds a value `verified`;
- drop an item you could not classify, instead of reporting it;
- put `evals/` inside the served package tree;
- score anything (that is the eval-answer skill).

## Related skills

- skill:eval-loop: the conductor. Import is its scrape step.
- skill:eval-answer: its `reference/ledger-schema.md` defines every file and
  field this skill writes.
- Pulling questions from production logs is a host concern: use a host-specific
  log-fetching skill, then this one once you have the text.
