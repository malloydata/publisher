<!-- What an improve agent must emit. -->

# Output contract

Before you reply, do the skill's Step 4: list the cases in the case file your
prompt names (all of them, not only this cluster's) that read an entity whose
meaning your edit changed. Report them; do not re-derive or repair their goldens.

Give the skill's report block (COMPONENT, EVIDENCE, DISAGREEMENT, DIAGNOSIS,
EDIT, EXPERT-TEST, PROBES, GOLDEN-SUSPECT), then, as the last thing in your
reply, ONLY this JSON object:

```
{"files": ["paths you changed"],
  "probes": [{"why": "the claim this checks", "query": "...", "result": "..."}],
  "edit": "one line, or NONE",
  "editTier": 1-5 from the skill's table, or null,
  "editKind": "describe, structure, define, curate or index (the skill's Step 3, 'State the kind')",
  "attestedBy": "a define edit only: who or what says the business means it; else null",
  "disagreement": "NONE, or what the diagnosis got wrong",
  "compiled": true or false,
  "syncedShaChanged": true or false,
  "meaningChanged": ["entities whose meaning changed; [] for a docs-only edit"],
  "goldenSuspect": [{"qid": "...", "entity": "..."}]}
```
