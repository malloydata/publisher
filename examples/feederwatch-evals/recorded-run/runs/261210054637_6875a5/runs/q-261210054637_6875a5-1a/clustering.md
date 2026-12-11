I've grouped the 18 diagnosed cases by shared cause into 7 clusters. Six of the 18 answers were correct: `biggest-count`, `provinces-2022`, `urban-richness`, `varthr-places`, `rocpig` and `species-10k-checklists`. They were diagnosed only because a field the model provides never reached the answerer. I don't have the coverage account that `diagnose.py` prints, so I can't say which other failing cases these clusters leave out.

| # | Cluster | Cases | Owner | Status |
|---|---|---|---|---|
| 1 | Species name field splits subspecies rows | 7 (2 of them correct answers) | model | **Primary**: a fact about the data, not agent behaviour |
| 2 | Season coverage not on any field | 3 | model | **Primary** |
| 3 | Searching only for fields, never for the count measure | 3 (all correct answers) | agent-skill | **Contributing**: also happens in passing cases, so it doesn't explain failures |
| 4 | State count's inclusion rule unwritten | 1 | model | Primary |
| 5 | Two site counts, nothing says which | 1 | model | Primary |
| 6 | Agent invents a grouping the model lacks | 1 | agent-skill | Primary, low confidence |
| 7 | Rows miscounted by hand | 1 | agent-skill | Primary |
| 8 | Species name ranks low for "species name" | 1 (correct answer) | retrieval | Low; may really be an answer-key issue |

**What the passing cases tell us:**
- **Cluster 3:** 8 of 50 passes (16%) also searched only for fields. That count includes these three cases, which are themselves passes, so this behaviour doesn't separate passing from failing. It shouldn't be sent to a skill edit as the root cause.
- **Cluster 1:** a species with subspecies rows (`yerwar-by-season`, Yellow-rumped Warbler) passed. So the doc gap makes the result a coin flip rather than failing every time.
- **Cluster 6:** three family questions passed (`richest-families`, `top-families-birds`, `families-checklists`). That doesn't fit the diagnosis that the model has no family field. It needs a check before anyone acts on it.

```json
{"clusters": [
  {"cluster_id": "species-name-field-splits-subspecies-rows",
    "qids": ["feederwatch-mallard-2022", "feederwatch-top-species-birds-2023", "feederwatch-top-species-checklists-2023", "feederwatch-widespread-species-2023", "feederwatch-foxspa-top-places-2022", "feederwatch-rocpig-2023", "feederwatch-species-10k-checklists-2023"],
    "owner": "model",
    "component": "get_context/model",
    "codes": ["AMBIGUOUS", "GUIDANCE-NOT-RETRIEVED", "NOT-RETURNED"],
    "rootCause": "species.common_name reads as 'the species' but holds subspecies-group and domestic-type rows as separate entries, so a filter or group on it undercounts a full species. The full-species roll-up lives only in species.species_level_code, a code with no name dimension, and its doc never says it is the field to count, group or filter 'a species' by, so a 'species name' search does not return it.",
    "evidence": "All seven cases turn on the same pair of fields and the same missing pointer from common_name to species_level_code. Five gave wrong numbers by grouping or filtering on common_name (e.g. Fox Sparrow excluding 'Fox Sparrow (Sooty)', top-species checklists about 3,900 short). Two (rocpig-2023, species-10k-checklists-2023) answered right by a route that hides the gap: a wildcard on common_name, and listing the whole source. This is a fact about the data, not a behaviour, so the controls cannot falsify it the way they would a behaviour. They do show it is a coin flip rather than deterministic: yerwar-by-season, a species with subspecies groups, passed. It would be falsified if a retrieval replay of a 'species name' search returned species_level_code in the failing calls, or if the failing queries undercounted for some reason other than subspecies rows. species-10k-checklists also carries a secondary, separate miss: observations.checklist_count ranked below checklists.checklist_count.",
    "confidence": "high"},
  {"cluster_id": "season-coverage-absent-from-model-docs",
    "qids": ["feederwatch-top-seasons-sites-2016", "feederwatch-sites-all-time", "feederwatch-richness-tx-all"],
    "owner": "model",
    "component": "get_context/model",
    "codes": ["RULE_UNWRITTEN", "ASSUMED"],
    "rootCause": "The data holds only seasons 2020-21 to 2023-24, and that fact lives only in README.md and publisher.json, which the answerer cannot read. No #(doc) on observations, season, season_label or the site/checklist measures states it, so questions that start earlier get the four loaded seasons reported as complete.",
    "evidence": "All three cases ask for a range that starts before 2020-21 (2016, all-time, 1987-88 onward), and each reported the loaded seasons as the full history. In the controls, seasons-covered and date-range passed because those questions ask for the coverage directly, and checklists-all passed with a golden presumably over loaded data. So the check succeeds when the question prompts it, and nothing on the fields prompts it otherwise. It would be falsified if a coverage line were already on a field these agents retrieved.",
    "confidence": "high"},
  {"cluster_id": "count-measures-unrequested-under-dimension-only-targets",
    "qids": ["feederwatch-provinces-2022", "feederwatch-urban-richness-2023", "feederwatch-varthr-places-2023"],
    "owner": "agent-skill",
    "component": "agent-call",
    "codes": ["WRONG-TYPE-OR-SCOPE", "NEVER-ASKED"],
    "rootCause": "For 'how many distinct X' questions the agent sent only dimension targets, so the model's named count measures (state_count, species_richness) were never requested, and it rebuilt them inline. CONTRIBUTING, not primary: all three answers were correct.",
    "evidence": "The behaviour is the same in all three: dimension-only targets and an inline count(...). It does not separate passes from failures. In the controls 8 of 50 passes (16%) also sent dimension-only targets, including these three cases, which are themselves passes. It stays a latent risk: an inline count drifts the moment the measure gains a grain rule or filter. It must not be routed to a skill edit as the root cause of any wrong answer in this run. The secondary note that species_richness does not surface for the plain phrase 'number of species recorded' is a retrieval or model observation and is unprobed.",
    "confidence": "medium"},
  {"cluster_id": "state-count-inclusion-convention-unwritten",
    "qids": ["feederwatch-states-count-2023"],
    "owner": "model",
    "component": "agent-call",
    "codes": ["RULE_UNWRITTEN"],
    "rootCause": "Neither state_province's doc nor state_count's doc says that the count includes PM (Saint-Pierre and Miquelon) and XX (unknown) as well as US and CA codes. That is an arbitrary business convention, so the agent excluded them and headlined 63.",
    "evidence": "A cluster of one. Considered merging with the dimension-only-targets cluster, because the agent also never searched for a measure. Rejected: the passing arm did not use state_count either and still matched, so the deciding factor is the unwritten inclusion rule, not whether the measure was retrieved. It would be falsified if state_count's doc already stated what it includes.",
    "confidence": "medium"},
  {"cluster_id": "site-count-measures-indistinguishable",
    "qids": ["feederwatch-sites-with-cats-2023"],
    "owner": "model",
    "component": "get_context/model",
    "codes": ["NOT-RETURNED", "AMBIGUOUS", "WRONG-PICK"],
    "rootCause": "sites.described_site_count (sites that filed a description, 16,864 in 2023) and observations.site_count (sites that submitted valid counts, 17,185) cover different populations. Neither doc says how they differ or which answers 'sites counting', and a generic 'number of sites' search returns only the sites-source measures.",
    "evidence": "Like cluster 1, two plausible fields with no doc that picks between them, but different entities, so a single change would not fix both. Kept separate. The passes sites-by-season, sites-20plus and sites-with-squirrels-2022 got the right population, so this is not systematic across site questions. Low case count.",
    "confidence": "medium"},
  {"cluster_id": "absent-grouping-answered-with-invented-proxy",
    "qids": ["feederwatch-woodpecker-share-2023"],
    "owner": "agent-skill",
    "component": "agent-call",
    "codes": ["ASSUMED"],
    "rootCause": "The agent saw that the requested grouping (woodpeckers as a family) has no stored field, built a genus-based proxy and headlined its 5.7% with the caveats after it. The shared analysis guidance has no rule for what to do when a requested grouping does not exist.",
    "evidence": "Open question before anyone acts: three family-level questions passed (richest-families-2023, top-families-birds-2023, families-checklists-2022). That fits poorly with 'no family field'. Either those goldens expect a refusal, or some family route exists and this diagnosis is wrong. Check those three transcripts first.",
    "confidence": "low"},
  {"cluster_id": "query-rows-miscounted-in-final-answer",
    "qids": ["feederwatch-places-200-sites-2022"],
    "owner": "agent-skill",
    "component": "construction",
    "codes": ["SYNTAX"],
    "rootCause": "The query was correct, but the agent counted its returned rows by hand and reported 28. The passing arm ran the same query and counted correctly.",
    "evidence": "Nothing else in the run is an error in reading results after a correct query. places-5000-checklists-2020, a question of the same shape, passed. A single stochastic slip; a repeat in a later run would justify a skill edit.",
    "confidence": "medium"},
  {"cluster_id": "species-common-name-ranks-low-for-species-name",
    "qids": ["feederwatch-biggest-count-2023"],
    "owner": "retrieval",
    "component": "get_context/retrieval",
    "codes": ["RETRIEVAL"],
    "rootCause": "The species-source copy of common_name ranks below latin_name and species_code for the phrase 'species name', although it is returned for 'common name' and for its own doc wording. The answer was correct via the join path observations.species.common_name.",
    "evidence": "Considered merging into cluster 1, which also involves 'species name' searches. Rejected: here the right field reached the answer and nothing undercounted. It may partly be an answer-key issue: the expected-entity list may need to accept the join-path id, which would make this an expected-entity correction rather than a retrieval defect.",
    "confidence": "low"}
 ],
 "reasoning": "Merges considered and rejected: (1) states-count-2023 into the dimension-only-targets cluster. The passing arm also skipped state_count, so the unwritten PM/XX rule is what separates them. (2) sites-with-cats into the species cluster. Both are 'two candidate fields, no doc picks one', but the entities differ and one change would not fix both. (3) biggest-count into the species cluster. The right field arrived and the answer was correct; at most it is a ranking or expected-entity issue. (4) The two correct species cases (rocpig, species-10k) were kept IN the species cluster rather than split out, because the same missing pointer from common_name to species_level_code explains them; their routes (a wildcard, listing the whole source) only hide it. Behavioural check against the 50 controls: only cluster 3 rests on a behaviour, and it fails the test. 8 of 50 passes (16%) sent dimension-only targets, and all three of its members are themselves passes, so it is contributing, not a root cause. Clusters 1 and 2 rest on facts about the data, not behaviour; the controls only show cluster 1 is a coin flip (yerwar-by-season passed). Cluster 6 is weakened by three passing family questions and needs a transcript check before routing. Coverage: diagnose.py's coverage account was not supplied, so these clusters account for the 18 diagnosed cases (12 wrong answers, 6 retrieval misses on correct answers) and say nothing about holdout, contaminated or unscored cases."}
```