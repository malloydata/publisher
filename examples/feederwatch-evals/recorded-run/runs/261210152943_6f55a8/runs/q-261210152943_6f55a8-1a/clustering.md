I clustered the 9 diagnosed cases into 5 groups. Four of those cases gave wrong answers. The other five answered correctly but were diagnosed because an entity they needed never reached the agent.

**I can't give the coverage account.** It's the list of non-passing cases that weren't diagnosed and why. `diagnose.py` prints it, and it wasn't in the input, so I can't say how much of the run's failures these clusters cover.

## Testing the behaviour cluster against the passing cases

The behaviour in question is "on a 'how many' question, the agent asks only for dimensions." Across the 59 passing cases:

- **Seven passes asked only for dimensions.** Four of them are the cases in this cluster (`states-count-2023`, `provinces-2022`, `varthr-places-2023`, `us-states-by-season`). The other three (`date-range`, `seasons-covered`, `season-dates-2023`) are questions about ranges and dates, where no measure is needed.
- **Every other count-style pass asked for at least one measure.** That includes `checklists-2023`, `sites-by-season`, `places-200-sites-2022` and `checklists-30plus-2023`.

So the behaviour does separate these four from the other count questions, and I've kept it as the primary cause. Two caveats:

- **Nothing here shows the behaviour produces wrong numbers.** All four answers were right. The finding is the retrieval miss itself, which this behaviour produces by definition, so the case for routing it to a skill edit rests on risk, not on a failure seen in this run.
- **Skipping the `malloy-analysis` skill goes with it, but doesn't explain it on its own.** Three of the four never opened that skill, against 12 of 59 passes (about 20%) that didn't open it. Four of those 12 (`places-5000-checklists-2020`, `places-200-sites-2022`, `density-birds-2020`, `checklists-30plus-2023`) skipped the skill and still asked for a measure. Also, `malloy-phrase-detection` was opened zero times in the passing cases. An edit made only there would probably never be read; whoever designs the fix needs to put it somewhere the agent opens even when it skips `malloy-analysis`.

## Findings that don't fit the one-case-per-cluster shape

- **The `state_count` doc is wrong, but it's filed only as a secondary code.** It says "states and provinces," but the measure also counts XX and PM, which gives 65 rather than the golden answer. It sits on `states-count-2023`, which belongs in the agent-skill cluster. It's a separate defect owned by the model and needs its own issue.
- **That doc defect blocks the agent-skill fix.** If the agent is steered toward `state_count` before the doc is corrected, three of the four cluster cases that are right today (`states-count-2023`, `varthr-places-2023`, `provinces-2022`) could become wrong. `us-states-by-season` is safer, because the agent filtered to `country = 'US'` itself. The doc correction has to land first, or in the same checkpoint.

## Merges I considered and rejected

- **Season-range gap with sites-with-cats.** Both are about which seasons and sites the data covers. The first is a fact absent from the observations docs; the second is a population claim on the sites source that the data contradicts. They need different edits to different entities.
- **`species_level_code` with `species_code_count`.** Both are species-field docs, but one is a false statement (it says "empty" where the value is NULL) and the other is an unlabelled sibling measure. One doc edit wouldn't fix both.
- **urban-richness with the agent-skill cluster.** Its agent searched for nothing at all (`searchTargets` 0), so dimension-only asking can't explain it. Its main miss is probably a scoring artefact: the required field reached the agent through a joined path and was counted as missed. Before any model edit, check whether the answer key should accept joined paths. That one is low confidence.

```json
{"clusters": [
  {"cluster_id": "dimension-only-targets-on-count-asks",
    "qids": ["feederwatch-states-count-2023", "feederwatch-varthr-places-2023", "feederwatch-provinces-2022", "feederwatch-us-states-by-season"],
    "owner": "agent-skill",
    "component": "agent-call",
    "codes": ["NEVER-ASKED", "WRONG-TYPE-OR-SCOPE"],
    "rootCause": "On 'how many distinct X' questions the agent sends only dimension targets, so the model's named distinct-count measure (observations.state_count) is never retrieved and the agent rebuilds the count inline or counts grouped rows by eye. All four answers were correct; the defect is the retrieval route, which breaks once a measure carries a population or grain rule.",
    "evidence": "Controls: of 59 passes, 7 sent dimension-only targets; 4 are these cases and the other 3 (date-range, seasons-covered, season-dates-2023) are range questions needing no measure. Every other count-style pass sent a measure target, so the behaviour separates. 3 of 4 never invoked malloy-analysis vs ~20% (12/59) of passes, but 4 no-skill passes still asked for measures, so skill-skipping contributes and does not by itself explain it. malloy-phrase-detection was never opened in any pass, so an edit there alone is unlikely to be read. Falsified if a retrieval replay of these questions with a measure target still fails to return state_count, or if count-style passes are found that sent dimension-only targets and received the measure anyway. No wrong answer in this run is shown to result from this behaviour. Caveat: states-count-2023 also carries a model-owned doc defect (state_count's doc says 'states and provinces' but the measure counts XX and PM too, giving 65); steering the agent to state_count before that doc is corrected could turn states-count-2023, varthr-places-2023 and provinces-2022 from right to wrong.",
    "confidence": "medium"},
  {"cluster_id": "observations-season-range-undocumented",
    "qids": ["feederwatch-top-seasons-sites-2016", "feederwatch-sites-all-time"],
    "owner": "model",
    "component": "agent-call",
    "codes": ["ASSUMED"],
    "rootCause": "The observations source and its season and season_label docs never state that the loaded data covers only [golden] through [golden] (only publisher.json, README.md and the sites doc say so), so the agent accepted a question's pre-2020 premise and presented partial results as complete.",
    "evidence": "Both cases asked about periods before [golden] (2016-17 onward, since 1987-88), and both reported partial figures as full-period answers without checking the range. seasons-covered and date-range passed when the range was asked directly, so the range can be found when asked; nothing tells the agent to look. Falsified if an answer run with the range stated on observations still accepts the pre-2020 premise, which would make this an agent-skill premise-checking gap instead.",
    "confidence": "high"},
  {"cluster_id": "species-level-code-null-documented-as-empty",
    "qids": ["feederwatch-species-10k-checklists-2023"],
    "owner": "model",
    "component": "model-definition",
    "codes": ["MISLED"],
    "rootCause": "species.malloy line 26 says species_level_code is 'empty' for hybrids, slashes and sp. entries, but the field returns NULL. A != '' filter compiles to COALESCE(x != '', true), which keeps the NULL group, so it was counted as a 42nd species.",
    "evidence": "Single case, high severity, wrong answer. It would gain more cases if other species counts filter species_level_code with != ''. Falsified if a probe of species_level_code shows empty strings rather than NULLs for those entries.",
    "confidence": "high"},
  {"cluster_id": "sites-source-population-undocumented",
    "qids": ["feederwatch-sites-with-cats-2023"],
    "owner": "model",
    "component": "construction",
    "codes": ["WRONG-PICK"],
    "rootCause": "The sites source includes sites with no valid counts in a season, but its doc says nothing about this and claims the same seasons as observations. Counting cat sites there gave 6,899 instead of observations.site_count split by sites.has_cats.",
    "evidence": "Similar passes (cats-share-2022, sites-with-squirrels-2022) got the right population, so choosing the counting source is not a run-wide behaviour. Kept apart from the season-range cluster because the defect is a population claim on a different entity. Falsified if a probe shows the sites source holds only sites that counted.",
    "confidence": "medium"},
  {"cluster_id": "joined-path-entity-scored-as-miss",
    "qids": ["feederwatch-urban-richness-2023"],
    "owner": "model",
    "component": "agent-call",
    "codes": ["NOT-RETURNED"],
    "rootCause": "The required key dimension:sites:housing_density_label reached the agent as observations:sites.housing_density_label and was scored as a miss under a listing scoped to one source. Separately, species.species_code_count sits beside species_richness, and nothing says which one 'number of species recorded' means.",
    "evidence": "Controls show this case sent no search targets (targetsMeasured false), so dimension-only asking does not explain it. The main miss looks like a scoring artefact and may belong to the answer key's entity matching rather than the model. Check that before any model edit. The species_code_count ambiguity is a separate risk only, not shown to cause any failure. Falsified if accepting joined paths in scoring clears the miss.",
    "confidence": "low"}
 ],
 "reasoning": "Merged the four count-question retrieval misses because one behaviour (dimension-only targets on a 'how many' ask) explains all four, and the controls show it separates them from every other count-style pass. Rejected merging the season-range gap with sites-with-cats: both concern which seasons and sites the data covers, but one is a fact absent from the observations docs and the other is a sites-source population claim the data contradicts, needing edits to different entities. Rejected merging species_level_code (a doc stating a false value) with urban-richness's species_code_count ambiguity (an unlabelled sibling measure): both are species-field docs, but no single edit fixes both. Rejected folding urban-richness into the agent-skill cluster because its agent sent no search targets at all and its miss looks like a joined-path scoring artefact. Not covered by any cluster: the state_count doc defect (says states and provinces, but includes XX and PM) appears only as a contributing code on feederwatch-states-count-2023. It needs its own model-owned issue and should land no later than any agent-skill edit that steers the agent to state_count. The coverage account from diagnose.py was not provided, so how much of the run's non-passing cases these clusters cover cannot be stated."}
```