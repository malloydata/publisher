I clustered the 6 diagnosed cases into 5 clusters. All 6 cases appear exactly once. Two decisions go against the per-case labels: one because of the passing cases you gave me, the other because the per-case notes in your input point at each other. I don't have the coverage list `diagnose.py` prints, so I can't say how many failing cases this run left out of diagnosis. Six cases is not all of the run's failures.

**Checking behaviour against the 24 passing cases:**
- **Searching only for dimensions, never a measure** (`feederwatch-states-count-2023`): `feederwatch-checklists-30plus-2023` also searched only dimensions (2 targets) and passed, so this behaviour alone doesn't explain the failure. I count it as contributing, not the root cause, and don't send the cluster to a skill edit. What changed the number was the agent dropping the XX and PM state codes, which no doc covers. That puts the cluster under `model`, not `agent-skill`.
- **Never searching with targets** (`feederwatch-urban-richness-2023`): only this case did it in the whole run, and it passed. Nothing in either group backs it as a cause, so it is contributing only.
- **Targets with no search text:** 7 of 24 passing cases had at least one, including both cases in the ranking clusters. It doesn't separate passes from failures, so I don't use it as a cause anywhere.

**Merges I considered:**
- **`birds_counted` and `checklist_count` ranking misses: kept apart.** Both are observations count measures pushed down by `birds_per_checklist`. But a rare-phrase search proved the `checklist_count` miss is a retrieval problem. The `birds_counted` miss was never probed that way, so it is still a model labelling problem. If the same probe on `birds_counted` finds it by a rare phrase, merge them under `retrieval`.
- **The two join-path cases: merged, owner `dataset`.** The `species:common_name` and `sites:housing_density_label` misses both happen because the expected-entity list names the joined source's own field. Retrieval returns the same field through the observations join, and both answers were right. Even with search targets, the urban case would have got the sites field only through the join. If a search did return the species-source or sites-source field itself and the answerer passed it over, this merge is wrong.
- **Season range with anything else: no.** It is the only case where the question went beyond the data, and nothing else shares its cause.

```json
{"clusters": [
  {"cluster_id": "expected-entities-name-joined-source-ids",
   "qids": ["feederwatch-widespread-species-2023", "feederwatch-urban-richness-2023"],
   "owner": "dataset",
   "component": "get_context/retrieval",
   "codes": ["LOW-RANK", "NEVER-ASKED", "WRONG-TYPE-OR-SCOPE"],
   "rootCause": "The expected-entity lists name a dimension by its joined source's own id (species:common_name, sites:housing_density_label; also season where season_label was reasonable), while retrieval and the answerer reach the same field through the observations join path, so a correct answer registers as a retrieval miss.",
   "evidence": "Both passed with correct numbers; both per-case diagnoses independently say the key is too strict about the join path. urban-richness's empty-target browsing is contributing only: it is the sole zero-target case in either group and it passed, so the controls cannot support it as cause. Falsified if a probe shows retrieval returning the joined source's own entity and the answerer passing it over.",
   "confidence": "medium"},
  {"cluster_id": "state-code-population-undocumented",
   "qids": ["feederwatch-states-count-2023"],
   "owner": "model",
   "component": "agent-call",
   "codes": ["NEVER-ASKED", "RULE_UNWRITTEN", "ASSUMED"],
   "rootCause": "Neither observations.state_count nor state_province says whether the XX and PM codes are in the counted population, so the answerer rebuilt the count inline and dropped them by its own choice, which moved the number off the golden.",
   "evidence": "The per-case owner was agent-skill for searching only dimensions on a 'how many' question, but the controls do not separate on that: feederwatch-checklists-30plus-2023 also searched only dimensions and passed. So the behaviour is contributing, and the doc silence is what changed the number. Falsified if documenting the codes leaves the agent still dropping them. In that case the skill's handling of 'how many' questions is the cause, and the owner goes back to agent-skill.",
   "confidence": "medium"},
  {"cluster_id": "season-coverage-outside-model-docs",
   "qids": ["feederwatch-richness-tx-all"],
   "owner": "model",
   "component": "agent-call",
   "codes": ["ASSUMED"],
   "rootCause": "The data covers only seasons 2020-21 to 2023-24, and that range appears only in README.md and fetch.sh, which the answerer cannot read. The agent therefore treated a 1987-88 to 2023-24 request as answerable and reported 207 species.",
   "evidence": "The only diagnosed case asking for seasons beyond the data. The all-season passes (checklists-all, paibun-all, evegro-by-season) ask nothing beyond the data, so they neither support nor contradict it. Falsified if the model already states the range somewhere get_context returns for season fields.",
   "confidence": "high"},
  {"cluster_id": "birds-counted-outranked-by-per-checklist-averages",
   "qids": ["feederwatch-top-species-birds-2023"],
   "owner": "model",
   "component": "get_context/model",
   "codes": ["NOT-RETURNED", "LOW-RANK"],
   "rootCause": "observations.birds_counted never ranks for 'total birds counted' wording, because two averages that share the words 'birds' and 'per checklist' outrank it, so totals depend on the agent listing the source's fields.",
   "evidence": "Answer was correct; a retrieval-only finding. Not merged with the checklist_count cluster because no rare-phrase probe has shown this is ranking and not labelling. If one retrieves birds_counted by a rare token, move this to retrieval and merge.",
   "confidence": "medium"},
  {"cluster_id": "checklist-count-outranked-by-sibling-measures",
   "qids": ["feederwatch-top-species-checklists-2023"],
   "owner": "retrieval",
   "component": "get_context/retrieval",
   "codes": ["RETRIEVAL", "LOW-RANK"],
   "rootCause": "Searches for the number of checklists a species was reported on rank birds_per_checklist and observation_count above observations.checklist_count, in both scoped and unscoped searches, although a rare phrase from its own doc retrieves it.",
   "evidence": "Shown by the rare-phrase probe against ordinary phrasing. Answer was correct, reached by listing the source's fields. Falsified if a retrieval replay with ordinary phrasing returns checklist_count near the top.",
   "confidence": "high"}
 ],
 "reasoning": "Merged widespread-species and urban-richness: both retrieval misses come from expected-entity ids naming a joined source's own field that retrieval returns only through the observations join, and both answers were right. Kept birds_counted and checklist_count apart even though birds_per_checklist outranks both: only checklist_count has the rare-phrase probe that makes it a retrieval finding, and merging would send a labelling problem to the retrieval tool. Moved states-count from agent-skill to model because the controls do not separate on its behaviour: checklists-30plus-2023 also searched only dimensions and passed, so that behaviour is contributing, and the undocumented XX/PM population is what changed the number. Urban-richness's zero-target browsing is likewise contributing only, being the one such case in either group, and it passed. Season coverage shares a cause with nothing else. The coverage account from diagnose.py was not supplied, so how many non-passing cases these clusters leave out is unknown."}
```