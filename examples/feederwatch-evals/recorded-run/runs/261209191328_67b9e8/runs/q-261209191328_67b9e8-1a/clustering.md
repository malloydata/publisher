I clustered the seven per-case diagnoses into four groups: one model defect that explains all four wrong answers, and three findings on cases that passed.

**Coverage.** I wasn't given `diagnose.py`'s coverage account, so I can't say how many non-passing cases fell outside these clusters (holdout, contaminated, other verdicts, unscored). The seven cases break down as four wrong answers (the three richness cases and `widespread-species`). The other three passed and were diagnosed because retrieval didn't deliver a needed field: `top-species-birds`, `top-species-checklists` and `states-count` all appear in CONTROLS as `match`.

**Cluster 1: two competing definitions of "species" (4 cases, owner model).** All four cases turn on the same contradiction. The `#(doc)` on `observations.species_richness` (feederwatch.malloy:31) says "how many species" means `count(species_code)`. The model header, the README and `species.malloy:26` say species means full species via `species_level_code`. The agents answered with 361, 227 and 124, all from counting codes, which include subspecies, hybrids, slashes and sp. entries.
- In three cases the doc was retrieved and followed or argued with. In `widespread-species` it was never retrieved and the contradiction surfaced as AMBIGUOUS.
- This is a model defect, not a behaviour, so the controls can't falsify it the way they would a behaviour. They do give a check: `richness-tx-all`, `avg-species-per-checklist-2023` and `richest-families-2023` passed.
- If `richness-tx-all` took the same code-counting route and still matched (for example because Texas has no subspecies entries), the cause is narrower than "the doc" and sits in the wording of the question.
- Slice: the four failures, with those three passes as guards. It needs answer runs, because three of the four failed after retrieval had delivered the field.

**Cluster 2: `checklist_count` on observations is displaced by measures with similar names (1 case, owner model).** `observations.checklist_count` doesn't come back even when searched with its own doc text. `checklists.checklist_count` ("Number of checklists.") and `birds_per_checklist` take its place. The answer was right only because the agent listed every observations measure in a second call.

**Cluster 3: `birds_counted` ranked out by plain-English phrasing (1 case, owner retrieval).** "total birds counted" doesn't return `birds_counted`, but distinctive tokens from its doc and the entity name do. The diagnosis proved that, so this one goes to the retrieval tool.

**Cluster 4: the agent searched dimensions only and rebuilt a measure inline (1 case, owner agent-skill, contributing).** The agent rebuilt `state_count` as `count(state_province)` instead of finding the named measure. The controls don't separate this behaviour:
- `checklists-30plus-2023` also passed using dimension-only targets.
- This case itself passed.
- No wrong answer anywhere in the run is attributed to this behaviour.

So it is a contributing finding only. It must not go to a skill edit as a root cause, and it stays unfalsified until a case where a measure carries a grain rule fails this way.

**Possible unmeasured member of clusters 2–3.** `barred-owl-checklists-2023` passed with the same shape: 2 measures, 1 bare target, 2 `get_context` calls, all checklist-related. It could share the cluster 2 miss without having been diagnosed. Clusters 2 and 3 can be tested quickly with a retrieval replay (`eval.py replay --slice`, no agent): their two cases plus `barred-owl-checklists-2023` and `birds-per-checklist-2023`.

```json
{"clusters": [
  {"cluster_id": "species-definition-contradictory",
   "qids": ["feederwatch-urban-richness-2023", "feederwatch-richness-fl-2023", "feederwatch-richness-2023", "feederwatch-widespread-species-2023"],
   "owner": "model",
   "component": "get_context/model",
   "codes": ["MISLED", "GUIDANCE-DECLINED", "AMBIGUOUS"],
   "rootCause": "The model defines 'species' two incompatible ways: the #(doc) on observations.species_richness (feederwatch.malloy:31) routes 'how many species' to count(species_code), which counts subspecies, hybrids, slashes and sp. entries, while the header, README and species.malloy:26 define species as full species via species_level_code. Every wrong count in the run (361, 227, 124, and the widespread-species ranking) follows the code-counting reading.",
   "evidence": "All four name the same doc line or the same pair of conflicting definitions; three retrieved the doc and acted on it, and widespread-species hit the same conflict without retrieving it (GUIDANCE-NOT-RETRIEVED contributing). checklists.species_on_checklist reuses species_richness, so it inherits the conflict. Falsifier: passing species-count cases (feederwatch-richness-tx-all, feederwatch-avg-species-per-checklist-2023, feederwatch-richest-families-2023). If any of them counted species_code and still matched for a reason other than having no sub-specific entries in scope, the doc is not the whole cause and question wording is. Not a behavioural cluster, so CONTROLS behaviour rates do not apply.",
   "confidence": "high"},
  {"cluster_id": "observations-checklist-count-displaced-by-sibling",
   "qids": ["feederwatch-top-species-checklists-2023"],
   "owner": "model",
   "component": "get_context/model",
   "codes": ["NOT-RETURNED"],
   "rootCause": "measure:observations:checklist_count (count(SUB_ID)) does not come back for checklist-count searches, even from its own doc text, because checklists.checklist_count ('Number of checklists.') and birds_per_checklist sit too close in name and doc and take its place. The answer was right only because a second call enumerated every observations measure.",
   "evidence": "Shown by the per-case search, where even its own doc text failed to retrieve it, which rules out the RETRIEVAL code. It passed, so it is a finding on a pass, not a wrong number. Falsifier: a retrieval replay where distinctive doc tokens do retrieve it would move it to retrieval. feederwatch-barred-owl-checklists-2023 (passed, 2 get_context calls, 1 bare target) has the same shape and may share this miss undiagnosed.",
   "confidence": "medium"},
  {"cluster_id": "birds-counted-ranked-out-by-plain-phrasing",
   "qids": ["feederwatch-top-species-birds-2023"],
   "owner": "retrieval",
   "component": "get_context/retrieval",
   "codes": ["RETRIEVAL"],
   "rootCause": "The search 'total birds counted' ranks birds_per_checklist and avg_birds_per_checklist but drops observations.birds_counted, whose doc begins 'Total birds counted', while distinctive doc tokens and the entity name do retrieve it. The model is adequate here and the ranking is wrong.",
   "evidence": "Proven by the paired probe the code requires: ordinary phrasing failed and rare tokens succeeded. The answer was right because the agent listed the source's fields. Kept separate from the checklist_count cluster despite the shared symptom (an observations measure displaced by *_per_checklist siblings) because there the doc text itself failed, which makes that one a model problem. Falsifier: if a replay shows 'total birds counted' failing because a sibling's doc genuinely matches better, it becomes NOT-RETURNED, owner model, and merges with the checklist_count cluster.",
   "confidence": "medium"},
  {"cluster_id": "count-asked-as-dimension-measure-rebuilt-inline",
   "qids": ["feederwatch-states-count-2023"],
   "owner": "agent-skill",
   "component": "agent-call",
   "codes": ["WRONG-TYPE-OR-SCOPE"],
   "rootCause": "CONTRIBUTING, not primary. For a 'how many X' question the agent searched dimension targets only, so measure:observations:state_count never came back and it rebuilt count(state_province) inline. That is harmless for a plain distinct count and risky for a measure that carries a grain or filter rule.",
   "evidence": "The CONTROLS do not separate this behaviour. feederwatch-checklists-30plus-2023 also passed with dimension-only targets, this case itself passed, and no wrong answer in the run comes from it. Under the controls rule it must not be routed to a skill edit as a root cause. It stays unfalsified until a case where an inline rebuild of a measure with a grain or filter rule produces a wrong number.",
   "confidence": "low"}
 ],
 "reasoning": "Considered merging the two passing-case misses (top-species-checklists and top-species-birds) because both show an observations measure displaced by checklist-flavoured siblings, both were recovered by enumerating fields, and both carry 1 bare target in 2 get_context calls. I kept them apart because the evidence assigns different owners: for birds_counted a distinctive-token probe succeeded (RETRIEVAL, owner retrieval), and for checklist_count its own doc text failed (NOT-RETURNED, owner model). Owners stay separate because they license different edits. Also, bare targets and 2-call enumeration appear in passing cases with no miss (birds-2022, richest-families-2023, barred-owl-checklists-2023), so that behaviour is not the cause. Considered putting states-count into the retrieval-miss group as another case where a model measure was rebuilt or worked around; I declined because its cause is the target type the agent asked for, not ranking, and the controls show dimension-only targeting in a pass (checklists-30plus-2023), so it is marked contributing and not routed as a root cause. Considered splitting widespread-species out of the species cluster because its contributing code is GUIDANCE-NOT-RETRIEVED, not a declined or misleading doc. I kept it in because the conflict between the two species definitions is the same and one resolution of that conflict would fix it too; how far the doc's retrieval matters is a question for the improve step. The species cluster is not behavioural, so CONTROLS behaviour rates were not used to falsify it; the passing species-count cases (richness-tx-all, avg-species-per-checklist-2023, richest-families-2023) are its guards. No coverage account from diagnose.py was supplied, so these clusters account for the 7 diagnosed cases only, not every non-passing case in the run."}
```