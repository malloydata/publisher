I've grouped the four diagnosed cases into **four separate clusters**. No two share a cause, so no single change would fix more than one of them.

**Coverage.** Only one of the four, `feederwatch-states-count-2023`, gave a wrong answer. The other three passed: they appear in your CONTROLS block as `match`, and were diagnosed only because a needed entity didn't reach the agent. So the clusters account for one wrong answer and three findings on passing cases. I don't have `diagnose.py`'s coverage printout for this run. I can't say whether any other non-passing cases were left out (holdout, contaminated, other verdicts), so check that before reading these clusters as the whole run. Because three diagnosed cases also sit in the controls, the falsifier has 22 independent rows, not 25.

**Checking behaviours against the passing cases:**
- **Skills opened:** this doesn't separate failures from passes. 3 of 25 passes never opened `malloy-analysis` (`top-species-birds-2023`, `evegro-by-season`, `checklists-30plus-2023`), so no cluster can blame it.
- **Targets with no search text:** this doesn't separate them either. About 8 of 24 measured passes had one, including `top-species-birds-2023` itself.
- **Never asking for a measure (states-count):** every measured pass included at least one `measure` target, so this behaviour may separate the groups. But I don't have states-count's own row, so the claim is untested, not confirmed. The main cause is a fact about the data: the docs don't say that PM/XX codes are counted. That puts the cluster at `model`, and I've listed the behaviour only as contributing.

**Proposed slices.** I haven't written these to `slices.json`, since I had no write access here:
- **states-count:** add the passing cases `top-states-checklists-2023`, `carwre-states-2023` and `us-share-2023`.
- **season fields:** add `evegro-by-season`.
- **birds_counted:** add `birds-2022` and `birds-by-month-2024`. These can be tested with a retrieval replay (`eval.py replay --slice`) rather than answer runs.
- **Key error (top-species-checklists):** goes to the golden repair path, not to improve.

```json
{"clusters": [
  {"cluster_id": "state-province-nonstate-codes-undocumented",
   "qids": ["feederwatch-states-count-2023"],
   "owner": "model",
   "component": "agent-call",
   "codes": ["ASSUMED", "WRONG-TYPE-OR-SCOPE", "RULE_UNWRITTEN"],
   "rootCause": "observations_base.malloy's state_province dimension and state_count measure do not say that the field holds non-state codes (PM, XX) or that the count includes them. The agent was left to assume what 'states and provinces' means, excluded them, and headlined 63.",
   "evidence": "This is the run's only wrong answer, and the gap is a fact about the data, so the owner is model. The behaviour 'no measure target, so state_count never came back' is contributing only: every measured pass asked for at least one measure, but this case's own control row is absent, so the behaviour is untested. It would be falsified if passes that break out by state_province (top-states-checklists-2023, carwre-states-2023, us-share-2023) also exclude or include PM/XX without the docs telling them which, and still match only because their goldens never depend on those rows.",
   "confidence": "medium"},
  {"cluster_id": "birds-counted-outranked-by-per-checklist-measures",
   "qids": ["feederwatch-top-species-birds-2023"],
   "owner": "model",
   "component": "get_context/model",
   "codes": ["NOT-RETURNED"],
   "rootCause": "An on-target unscoped search for 'total birds counted' did not return observations.birds_counted, while birds_per_checklist and avg_birds_per_checklist did. The doc already matches the phrasing, so it is unresolved whether the fault is in labelling or in retrieval ranking.",
   "evidence": "The answer was correct, found only by listing the source's measures in a scoped call. Bare targets do not separate this case from the passes (about 8 of 24 have one), so call style is not the cause. A distinctive-phrase probe of birds_counted's own doc would move this to RETRIEVAL if a rare token finds it and ordinary phrasing does not. Comparing with birds-2022 and birds-by-month-2024, which ask for bird totals and passed, would show whether birds_counted surfaces for other phrasings. If the answer rebuilt the sum from bird_count instead of using birds_counted, that is a separate agent-skill concern, not part of this cluster.",
   "confidence": "low"},
  {"cluster_id": "season-sibling-dimensions-indistinguishable",
   "qids": ["feederwatch-widespread-species-2023"],
   "owner": "model",
   "component": "construction",
   "codes": ["WRONG-PICK", "AMBIGUOUS"],
   "rootCause": "observations exposes both season and season_label, and sites and checklists each carry another season. No doc says which one to filter or compare on, so the agent picked season_label although season was returned (rank 7).",
   "evidence": "The answer was correct and there was no retrieval miss, so the finding is that the siblings can't be told apart, not a wrong number. It would be falsified if the season docs already distinguish the fields, or if evegro-by-season, the other season-driven pass, picked season for a reason the docs give. Part of the signal may come from the expected-entities rule counting the field the query used rather than the fields retrieval delivered. That belongs to the scorer and is noted, not merged.",
   "confidence": "medium"},
  {"cluster_id": "expected-entity-keyed-to-joined-source-id",
   "qids": ["feederwatch-top-species-checklists-2023"],
   "owner": "dataset",
   "component": "dataset",
   "codes": ["BAD-REFERENCE"],
   "rootCause": "expectedEntities lists dimension:species:common_name by the species source's own id, but queries reach that field through observations as species.common_name. The answerer was given that path, used it, and answered correctly.",
   "evidence": "The miss is in the key, not the model. It would be falsified only if a probe showed the species source's own common_name never surfaces for a species-name search. This goes to golden repair, not to improve.",
   "confidence": "medium"}
 ],
 "reasoning": "Considered merging the season ambiguity with the join-path key error, since both show a correct answer flagged by the expected-entities check. Kept apart: in one the model really has indistinguishable sibling fields (model), in the other the key names the wrong path (dataset), and no single edit fixes both. Considered merging states-count with birds_counted as 'needed measure not retrieved'. Kept apart: states-count never asked for a measure and its wrong number comes from undocumented PM/XX codes, while birds_counted was asked for on-target and not returned, so the causes and components differ. Checked behavioural explanations against the controls. Skills opened (3/25 passes skipped malloy-analysis) and targets with no search text (about 8/24 passes) do not separate the groups, so no cluster rests on them. The missing measure target in states-count is listed as contributing, untested because that case's control row is absent. Three of the four diagnosed cases are passes, and no coverage account was provided, so these clusters should not be read as covering every non-passing case in the run."}
```