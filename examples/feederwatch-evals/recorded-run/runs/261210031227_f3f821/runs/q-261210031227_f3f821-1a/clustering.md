I sorted the 19 diagnosed cases into 7 clusters. 12 cases fall into two large clusters: one is the agent not finding the model's count measures, the other is species names that leave out subspecies rows. I couldn't confirm what the clusters fail to cover: `diagnose.py` normally prints that list, and it wasn't in your input. Check it before reading these 19 cases as all of the run's failures.

### Checking the behaviour cluster against the passing cases

`agent-never-found-count-measure` (7 cases) is the only cluster built on agent behaviour: the agent sent dimension targets only on "how many distinct X" questions. I compared that against the 53 passing cases:

- **It separates the groups.** [golden] of the 53 passes sent dimension targets only. Six of those are this cluster's own correct answers that never found the measure. The other four (`date-range`, `seasons-covered`, `season-dates`, `biggest-count-2023`) ask questions that need no count measure. Clean passes asking the same kind of question sent a measure target and got the measure back, with the same model docs: `richness-2023`, `richness-tx-all`, `richness-on-2021`, `checklists-2023` and `sites-all-time`. So the docs work when the agent asks, which makes this `agent-skill`, not `model`.
- **It's a weak cause of wrong numbers.** 6 of the 7 cases got the right answer. Only `states-count-2023` was wrong, and only because the agent rebuilt the count itself and then dropped the XX and PM codes on its own judgment. I've marked confidence medium for that reason.
- **The skill edit won't reach every case.** `varthr-places-2023` and `us-states-by-season` opened no skill at all. `malloy-phrase-detection` was opened 0 times in the passing cases. That makes `malloy-analysis` the only file a skill edit would reach, and it would still miss 2 of the 7.

### One contradiction to resolve first

`woodpecker-share-2023` was diagnosed as "the model has no bird-family field". But three family questions passed: `richest-families-2023`, `top-families-birds-2023` and `families-checklists-2022`. Either a family field exists, or those answers' reference answers accept a proxy built from names. Read one of those transcripts before acting on that cluster. Confidence is low.

### Which run tests each fix

- **Retrieval replay:** `species-source-entity-not-returned` and `birds-counted-not-returned-for-plain-wording`, because the field never came back.
- **Answer runs:** `species-name-excludes-subspecies-groups` and `site-count-measures-indistinguishable`. In some of these cases the needed field arrived and the agent still picked the wrong one.
- **Outside this loop:** the three `agent-skill` clusters go back to the shared skill.

Suggested slices to test each fix on:

| Cluster | Passing cases to add |
|---|---|
| species-level cluster | `top-species-on-2023`, `top-species-tx-2021`, `cardinals-ny-2022`, `evegro-by-season` |
| count-measure cluster | `richness-2023`, `richness-tx-all`, `checklists-2023` |
| site-count cluster | `sites-with-squirrels-2022`, `sites-by-season`, `cats-share-2022` |

```json
{"clusters": [
  {"cluster_id": "agent-never-found-count-measure",
   "qids": ["feederwatch-states-count-2023", "feederwatch-richness-fl-2023", "feederwatch-urban-richness-2023", "feederwatch-provinces-2022", "feederwatch-varthr-places-2023", "feederwatch-checklists-100birds-2022", "feederwatch-us-states-by-season"],
   "owner": "agent-skill",
   "component": "agent-call",
   "codes": ["NEVER-ASKED"],
   "rootCause": "On 'how many distinct X' questions the agent sends only dimension targets, so the model's named count measure (state_count, species_richness, checklist_count) is never retrieved. The agent rebuilds it inline as count(), which leaves room for filters it picks itself, such as dropping XX/PM in states-count-2023.",
   "evidence": "All 7 sent dimension targets only. In the 53 passes, every other count question (richness-2023, richness-tx-all, richness-on-2021, checklists-2023, sites-all-time) sent a measure target and got the measure under the same docs, so the docs are adequate when asked. The 4 other dimension-only passes need no count measure. So the behaviour separates the groups, and the owner is agent-skill. It is a weak cause of wrong numbers: 6 of 7 answered correctly, and the one wrong answer also needed the agent's own population filter. 5 of 7 opened malloy-analysis and 2 opened no skill. malloy-phrase-detection was opened 0 times in the passes, so a skill edit only reaches malloy-analysis. Proved wrong if a count question that sent a measure target still missed the measure, which would make it model NOT-RETURNED.",
   "confidence": "medium"},
  {"cluster_id": "species-name-excludes-subspecies-groups",
   "qids": ["feederwatch-top-species-birds-2023", "feederwatch-mallard-2022", "feederwatch-foxspa-top-places-2022", "feederwatch-top-species-checklists-2023", "feederwatch-yerwar-by-season", "feederwatch-rocpig-2023"],
   "owner": "model",
   "component": "get_context/model",
   "codes": ["WRONG-PICK", "ASSUMED", "AMBIGUOUS", "NOT-RETURNED"],
   "rootCause": "species.common_name and species.species_code treat subspecies groups, domestic types and similar forms as separate rows. Their docs do not say so or point to species.species_level_code as the full-species roll-up, and the species_code doc names the English name as the full-species test. Agents therefore filter or group by name and under-count species that have subspecies groups.",
   "evidence": "All six filter or group species by common_name or species_code. The five wrong answers are short by exactly the subspecies or domestic-type rows that species_level_code folds in. In yerwar and top-species-birds species_level_code was in context and still not picked, so the doc gap, not retrieval, decides it. The passing single-species cases (cardinals, blujay, evegro, amecro, paibun, pinsis, amegfi) appear to concern species without such siblings, which fits a data-driven cause; this is not verified. Proved wrong if a passing case grouped by common_name over a species with subspecies groups and still matched, or if a common_name doc that names species_level_code leaves agents choosing common_name (that would make it agent-skill). rocpig-2023 answered correctly and is here for the species_level_code retrieval miss.",
   "confidence": "high"},
  {"cluster_id": "species-source-entity-not-returned",
   "qids": ["feederwatch-widespread-species-2023", "feederwatch-biggest-count-2023"],
   "owner": "model",
   "component": "get_context/model",
   "codes": ["NOT-RETURNED"],
   "rootCause": "dimension:species:common_name is not retrieved for generic phrasing like 'species name'. Only the observations-joined copy comes back, so any field reached only through the species source goes unseen.",
   "evidence": "Both answered correctly through the join copy. Both diagnoses name the same entity and the same wording mismatch: the doc says \"English common name\", the agents searched \"species name\". Test with a retrieval replay. Proved wrong if 'species name' scoped to the species source returns it, which would make it agent-call scope. widespread also needed a second query because no dimension names the full species behind species_level_code. That part borders the subspecies cluster.",
   "confidence": "medium"},
  {"cluster_id": "site-count-measures-indistinguishable",
   "qids": ["feederwatch-sites-with-cats-2023"],
   "owner": "model",
   "component": "get_context/model",
   "codes": ["AMBIGUOUS"],
   "rootCause": "observations.site_count (sites that submitted valid counts) and sites.described_site_count (sites that filed a description) cover different populations, and no doc says which one 'sites counting in a season' means. The sites source doc says it holds the same seasons as observations, which points agents to the wrong one.",
   "evidence": "A single case. The sites-with-squirrels-2022 and cats-share-2022 passes ask the same kind of site-attribute question and passed, so the ambiguity does not always lead to a wrong pick. Read their routes before an edit. Proved wrong if their passing route also used described_site_count.",
   "confidence": "medium"},
  {"cluster_id": "proxy-substituted-for-absent-grouping",
   "qids": ["feederwatch-woodpecker-share-2023"],
   "owner": "agent-skill",
   "component": "agent-call",
   "codes": ["ASSUMED"],
   "rootCause": "When the requested grouping (bird family) does not exist in the model, the agent reports a figure from a name-and-genus heuristic as the answer instead of saying it cannot answer as asked. The analysis skill has no step for that situation.",
   "evidence": "A single case. This is contradicted by richest-families-2023, top-families-birds-2023 and families-checklists-2022, which all passed: either a family field exists, which would make this a model or retrieval issue, or those reference answers accept a proxy. Settle that before routing.",
   "confidence": "low"},
  {"cluster_id": "row-count-tallied-by-eye",
   "qids": ["feederwatch-species-10k-checklists-2023"],
   "owner": "agent-skill",
   "component": "construction",
   "codes": ["SYNTAX"],
   "rootCause": "The agent listed the rows above the threshold and counted its own output by eye, getting it wrong, instead of counting with count() inside the query.",
   "evidence": "The query and the reference answer are correct; the error is in transcribing the count. The passing arm counted with count() inside the query. Proved wrong if the number of rows the query returned differs from the reference answer.",
   "confidence": "high"},
  {"cluster_id": "birds-counted-not-returned-for-plain-wording",
   "qids": ["feederwatch-top-species-tx-2021"],
   "owner": "model",
   "component": "get_context/model",
   "codes": ["NOT-RETURNED"],
   "rootCause": "measure:observations:birds_counted is retrieved only by its identifier, not by 'total bird count' or a near-verbatim copy of its doc, and birds_per_checklist outranks it.",
   "evidence": "Answered correctly only because a second call listed every field of the observations source. rocpig-2023 also got birds_counted only from an untargeted listing, which supports this. It stays in the subspecies cluster because that is its primary miss. Test with a retrieval replay. Proved wrong if the same plain-English search returns it in a fresh replay.",
   "confidence": "medium"}
 ],
 "reasoning": "Considered merging species-source-entity-not-returned into species-name-excludes-subspecies-groups because both concern the species source. Kept them apart: one is about what a name means (a doc on how subspecies roll up), the other is about retrieving an entity by generic wording, and they need different tests (answer runs vs retrieval replay). Considered merging birds-counted-not-returned-for-plain-wording with species-source-entity-not-returned as one NOT-RETURNED cluster. Rejected: different entities and wording gaps, and one shared code is not one shared cause. Kept it out of agent-never-found-count-measure because there the agent did ask for a measure. Considered moving checklists-100birds-2022 into site-count-measures-indistinguishable, since it also has two same-named count measures with different grains. Kept it with the count-measure cluster because the measure was never asked for, and its answer was right. Kept states-count-2023 in the count-measure cluster even though the wrong number came from the agent's XX/PM exclusion: with state_count there is no inline filter to choose. The silent state_province doc on non-US/CA codes is a secondary model thread worth probing. Considered a model owner for the count-measure cluster, since four case diagnoses said model. Rejected: the passing count questions found the measures under the same docs as soon as they sent a measure target, so perfect docs would not have changed the dimension-only targeting. Kept row-count-tallied-by-eye separate from that cluster: its query was right and only the reading of the output was wrong. I did not have diagnose.py's list of excluded failing cases, so these 19 cases may not be all of the run's failures."}
```