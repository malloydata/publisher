Before clustering, one thing about the input: **8 of the [golden] diagnosed cases passed this run.** They appear in CONTROLS (urban-richness, provinces, varthr-places, top-species-birds, top-species-checklists, biggest-count, yerwar-by-season and rocpig) and are risks that haven't caused a wrong answer yet. Only 5 cases actually got the wrong answer: states-count, species-10k, mallard, widespread-species and sites-with-cats.

**Checking the behaviour clusters against the passes:**
- **Searching dimensions only.** Of the 45 passes, 6 sent dimension targets only and 3 sent no targets at all. Of the 4 count questions where the agent searched dimensions only, 3 passed. Only states-count failed, and it failed because the agent dropped XX and PM by its own judgment. That is a different behaviour, and no pass shows it. So the dimension-only search does not separate failures from passes. I marked that cluster `contributing` and put states-count in its own cluster.
- **Typing a single-row value as a measure** (biggest-count) happened once, and that case passed. With one case it can't be tested either way.
- **Retrieval ranking** clusters on how the search engine ranks results, not on agent behaviour, so the controls don't apply to it.

**A conflict between the goldens.** The mallard golden counts domestic types under the parent species, but the widespread-species golden counts raw `species_code`. Making the roll-up guidance clearer in the model fixes mallard and makes widespread-species worse unless the dataset key names one reading. These two have to be decided together.

I did not write slices to `slices.json` because no set path was given. Each cluster below lists its own qids. To build the slices, pair them with passes that share the same tags, for example paibun-all and pinsis-2020 for the species roll-up cluster, and sites-with-squirrels-2022 for the sites one.

```json
{"clusters": [
  {"cluster_id": "species-total-rollup-undocumented",
   "qids": ["feederwatch-mallard-2022", "feederwatch-yerwar-by-season", "feederwatch-rocpig-2023"],
   "owner": "model",
   "component": "get_context/model",
   "codes": ["AMBIGUOUS", "NOT-RETURNED"],
   "rootCause": "Neither the species.common_name doc nor the species.species_level_code doc says that a total for a named species should roll subspecies groups and domestic types up to the parent species through species_level_code. common_name does not warn that it names only one list entry, and species_level_code never uses the word 'name', so a search for a species name does not return it.",
   "evidence": "All three filtered by species name on common_name instead of species_level_code. Mallard filtered on the exact name and undercounted by 1,948. Yerwar and rocpig rebuilt the roll-up by hand (rocpig used a name prefix) and were right only by chance. This is wrong if a passing species-total case, such as paibun-all or pinsis-2020, got species_level_code back from a species-name search and still undercounted. In that case the gap is in how the agent built the query, not in the docs. Rocpig also missed observations.birds_counted, which overlaps with the sibling-ranking cluster.",
   "confidence": "medium"},
  {"cluster_id": "distinct-count-measure-never-requested",
   "qids": ["feederwatch-urban-richness-2023", "feederwatch-provinces-2022", "feederwatch-varthr-places-2023"],
   "owner": "model",
   "component": "agent-call",
   "codes": ["NEVER-ASKED"],
   "rootCause": "CONTRIBUTING, not primary. For 'how many distinct X' questions the agent sent only dimension targets, so the named count measures (species_richness, state_count) never came back. The observations source doc does not mention states, provinces or the species_richness measure by name, so nothing in it cues the agent to search for a measure.",
   "evidence": "All three passed and their hand-rebuilt counts match the measures today. Searching dimensions only does not separate passes from failures: 6 of the 45 passes did it, and 3 of the 4 count cases that did it passed. This only becomes a wrong answer if one of these measures gains a filter or grain rule, so it is a latent risk, not a root cause. Do not send it to eval-improve as the cause of a failure. The per-case owner was split between model (doc does not name the measure) and agent-skill (no measure targets sent). Model is listed because the doc gap is the part the repo can change.",
   "confidence": "medium"},
  {"cluster_id": "total-measure-outranked-by-sibling-ratio",
   "qids": ["feederwatch-top-species-checklists-2023", "feederwatch-top-species-birds-2023"],
   "owner": "retrieval",
   "component": "get_context/retrieval",
   "codes": ["RETRIEVAL"],
   "rootCause": "In ranked search across several targets, a total or count measure (observations:checklist_count, observations:birds_counted) ranks below a sibling average or ratio measure in the same source (birds_per_checklist, avg_species_per_checklist), even when the search text nearly repeats the total measure's doc.",
   "evidence": "Both cases asked for the total, got the sibling ratio back, and recovered by listing the observations source's fields. Both passed. The scoped search finds birds_counted, so the defect is in ranking, not in the docs. This is wrong if the unscoped search also misses the total when no sibling ratio exists. top-species-birds also has a key id mismatch (observations:species.common_name vs species:common_name), which belongs to the dataset owner and is not part of this cluster.",
   "confidence": "medium"},
  {"cluster_id": "state-population-narrowed-by-agent-judgment",
   "qids": ["feederwatch-states-count-2023"],
   "owner": "agent-skill",
   "component": "agent-call",
   "codes": ["WRONG-TYPE-OR-SCOPE"],
   "rootCause": "The agent removed XX and PM from a distinct-state count on its own judgment and reported 63 as the headline answer instead of the model's number.",
   "evidence": "Three passing cases searched the same way (dimensions only, count rebuilt by hand) and got the right answer, so the search behaviour is not what made this one fail. The exclusion is what separates it, and no pass did that. This is wrong if retrieving measure:observations:state_count would not have stopped the exclusion. That is untested.",
   "confidence": "medium"},
  {"cluster_id": "species-level-null-bucket-counted",
   "qids": ["feederwatch-species-10k-checklists-2023"],
   "owner": "model",
   "component": "construction",
   "codes": ["SCOPE"],
   "rootCause": "Grouping on species.species_level_code produces a null group (hybrids, slashes, 'sp.') holding 14,058 checklists in [golden], and the field doc does not say that this group is not a species.",
   "evidence": "Same field as the roll-up cluster but a different gap: that cluster is about which field to filter on, this one is about a null group inside the right field. Clearer roll-up docs would push more cases into grouping by species_level_code and spread this problem, so the two should not be merged.",
   "confidence": "high"},
  {"cluster_id": "golden-species-grain-conflicts-model",
   "qids": ["feederwatch-widespread-species-2023"],
   "owner": "dataset",
   "component": "dataset",
   "codes": ["AMBIGUOUS-REFERENCE"],
   "rootCause": "The golden counts raw species_code, while the model defines a species through species_level_code (14,180 for Junco). The key does not say which reading a 'which species' question uses.",
   "evidence": "The ranking is the same under both readings, and only the reported number differs. This golden conflicts with the mallard golden, which assumes the roll-up. Any model edit from species-total-rollup-undocumented will push this case the wrong way unless the key names one reading.",
   "confidence": "high"},
  {"cluster_id": "site-count-measures-ambiguous",
   "qids": ["feederwatch-sites-with-cats-2023"],
   "owner": "model",
   "component": "get_context/model",
   "codes": ["NOT-RETURNED"],
   "rootCause": "Two measures, sites.described_site_count and observations.site_count, both answer 'number of sites'. Nothing says that 'sites that counted' means observations.site_count, or that described_site_count includes site-seasons with no valid checklist.",
   "evidence": "sites-with-squirrels-2022 and sites-by-season passed with the same pair of measures, so the ambiguity causes failures only some of the time. If those passes picked described_site_count and still matched, the defect is in the wording of this case's question, not in the model.",
   "confidence": "medium"},
  {"cluster_id": "row-value-typed-as-measure",
   "qids": ["feederwatch-biggest-count-2023"],
   "owner": "agent-skill",
   "component": "agent-call",
   "codes": ["WRONG-TYPE-OR-SCOPE"],
   "rootCause": "The agent typed 'maximum count' as a measure target when the concept is the row-level dimension observations.bird_count, then rebuilt it from birds_counted at a grain that only holds while there is one row per group.",
   "evidence": "Single case and it passed, so it can't be tested against the controls. max-amecro-2023 and max-pinsis-2020 passed with measure targets, and nothing shows how they found the value.",
   "confidence": "low"}
 ],
 "reasoning": "I considered three merges and made none. (1) species-10k with the roll-up cluster, because both involve species_level_code. Kept apart because one is about which field to filter on and the other is about a null group inside the right field, so different doc edits fix each. (2) states-count with the three dimension-only passes, because all four have the same per-case code. Kept apart because the controls show the dimension-only search passing 3 times out of 4. Only the population exclusion separates the failure, and that cluster is marked contributing so it is not routed as a root cause. (3) widespread-species with the roll-up cluster, because both are about species grain. Kept apart because the owners differ (dataset vs model) and the goldens disagree with each other: mallard assumes the roll-up and widespread assumes raw species_code. That conflict should be settled before any model edit to species docs. rocpig fits both the roll-up cluster and the sibling-ranking cluster (it missed birds_counted too). I put it in the roll-up cluster because its per-case owner is model and its species-name miss matches yerwar's. 8 of the [golden] diagnosed cases passed, so only states-count, species-10k, mallard, widespread-species and sites-with-cats are failures that need fixing now. The rest are latent risks."}
```