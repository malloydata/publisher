<!-- What a diagnose agent must emit. Read this before writing your reply. -->

# Output contract

A script reads your reply. Emit the object as the LAST thing in it, with nothing
after it. Prose before it is expected: the codes must follow from it.

**Two objects, two jobs. Emit only yours.** A per-case diagnosis emits the
first; run-level clustering emits the second. Each validator rejects the other
shape, so a reply in the wrong one is dropped.

## Per case (Step 1-4)

```json
{"probes": [{"why": "the claim this checks", "query": "query or search text",
             "result": "what came back, briefly"}],
  "reasoning": "how the components resolved, in order: what you ruled out, and why",
  "component": "one of the six",
  "primary_code": "one code, verbatim from the skill",
  "contributing_codes": ["zero or more, verbatim"],
  "owner": "one owner from the skill's list (SKILL.md, Components)",
  "sufficiency": "sufficient | insufficient | unknown",
  "severity": "high | medium | low",
  "confidence": "high | medium | low",
  "diagnosis": "the suspected entity, file, or root cause, in one or two sentences",
  "subject": "what the cause is about, as the model names it: a field (`orders:net_revenue`), a term, or a source",
  "sharedWith": "a short phrase naming what other cases would share this cause"}
```

`probes` must not be empty: it records that you checked. A reply with none is
read as `sufficiency: unknown`. A reply whose `owner`, `component` or
`primary_code` the skill does not define, or whose code is a speed finding's, is
not grouped.

## Per run, clustering (Step 5)

```json
{"clusters": [
  {"cluster_id": "short-kebab-slug",
    "qids": ["every case in this cluster"],
    "owner": "one its members hold",
    "component": "the shared component",
    "subject": "what the cause is about: the field, term or source",
    "codes": ["the primary codes present"],
    "rootCause": "one or two sentences: the ONE thing explaining all of them",
    "standing": "primary | contributing | unfalsified (Step 5)",
    "evidence": "why these belong together, and what would prove it wrong",
    "confidence": "high | medium | low"}
 ],
 "reasoning": "what you considered merging and chose not to, and why"}
```

Order clusters by the number of qids, descending. Every diagnosed case appears
in exactly one cluster; a case that shares a cause with nothing is a cluster of
one. `diagnose.py` enforces both: a case in two clusters is kept in the first, a
case in none becomes its own cluster, and an owner none of the members holds is
replaced by one they hold. It prints each change.

`cluster_id` names the DEFECT, never the remedy: `index-values-not-whole`, not
`index-measures-missing-rounding`, which picks a fix before anyone weighed the
alternatives. An id containing `missing`, `should`, `add`, `fix` or `use` is a
remedy.
