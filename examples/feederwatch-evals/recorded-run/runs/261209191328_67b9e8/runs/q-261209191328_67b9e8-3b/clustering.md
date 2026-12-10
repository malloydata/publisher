I clustered the three diagnosed cases into three clusters of one case each. None of them shares a root cause with another closely enough to merge.

**Before the clusters, two things about the input:**
- **All three cases passed.** Each one is in the CONTROLS list with `verdict: match`, so these are retrieval misses on correct answers, not wrong answers. That means the controls can't be used the usual way. The diagnosed cases are themselves part of the 25 passes, so there's no failing group to compare against. What the controls can still show is which other passing cases have the same pattern and may have had the same miss without being diagnosed. I name those below.
- **I don't have the coverage account.** `diagnose.py` prints one, but it isn't in what you gave me. So I can't say how many non-passing cases these clusters leave out, and that should be checked before reading them as the whole run.

**1. `count-question-measure-not-requested`** (feederwatch-states-count-2023; agent-skill)
- **What happened:** for a "how many" question, the agent sent only dimension targets (`targetTypes: {dimension: 2}`) and rebuilt `state_count` itself as `count(state_province)`.
- **Against the controls:** only 2 of the 25 passes sent no measure target. One is this case. The other is `feederwatch-checklists-30plus-2023`, also a count question. So the pattern is rare and does pick out this case. But with n=1, and no wrong answer to explain, it is unfalsified rather than confirmed.
- **Next step:** check whether checklists-30plus also rebuilt `checklist_count` itself. If it did, it belongs in this cluster.
- **Who fixes it:** the agent-skill owner, outside this loop. Testing a fix needs answer runs, because the miss is in what the agent asks for, not in retrieval.

**2. `observations-site-count-unlabelled`** (feederwatch-widespread-species-2023; model)
- **What happened:** the search "number of sites" returns `sites.described_site_count` and `sites.site_description_count`. These count only site-seasons that have a description. `observations.site_count`, the one the question needs, has no wording that matches the phrase.
- **Against the controls:** this is a fact about the model, not about agent behaviour, so the controls neither support nor contradict it.
- **Next step:** `feederwatch-sites-20plus-2023` is a passing site-count case that had one failed query on the way. Check whether it hit the same wrong ranking.
- **How to test a fix:** a retrieval replay of a slice containing widespread-species, sites-20plus and a few other passing site/species cases.

**3. `plain-total-outranked-by-ratio`** (feederwatch-top-species-birds-2023; retrieval)
- **What happened:** the unscoped search "total birds counted" returned only `birds_per_checklist`-type ratio measures, not `observations:birds_counted`.
- **Against the controls:** the behaviour that followed (a second `get_context` call listing fields, with one target that had no search text) is common in passes. 11 of 25 made two or more calls, and 6 of 25 had a target without search text. So that behaviour isn't the cause and only contributes.
- **The proof is weaker than the skill requires.** To call something a retrieval defect, the skill asks for a search on a rare word from the field's own doc. What was actually run is a search pinned to the observations source, which only changes the scope. Until the rare-word search is run, this could still be a labelling problem in the model.
- **Next step:** `feederwatch-birds-2022` and `feederwatch-birds-by-month-2024` have exactly the same profile: two measures, two calls, one target without search text. Check whether their traces show the same miss.

**What I considered merging and didn't:**
- **2 with 3:** both are a plain observations count/total losing to a sibling measure. But in case 2 the field has no matching wording (a model fix), while case 3 is a ranking problem on a field that is described (a retrieval fix). Merged, the cluster would license a model edit for a retrieval problem.
- **1 with 2:** both involve a named count on observations not reaching the agent. But in case 1 the agent never asked for a measure, so whether `state_count` is labelled well was never tested.

```json
{"clusters": [
  {"cluster_id": "count-question-measure-not-requested",
   "qids": ["feederwatch-states-count-2023"],
   "owner": "agent-skill",
   "component": "agent-call",
   "codes": ["WRONG-TYPE-OR-SCOPE"],
   "rootCause": "For a 'how many X' question the agent breaks the ask into dimension targets only and never sends a measure target, so the model's named count measure (state_count) cannot come back and the agent rebuilds it inline as count(state_province). That gives the right number only while the measure is a plain count().",
   "evidence": "Trace: targetTypes {dimension: 2}, no measure target, one get_context call. Controls: only 2 of 25 passes sent no measure target, and one of those is this case, so the pattern is rare and does pick it out. But n=1 and the answer was correct, so the claim is unfalsified, not confirmed. The other dimension-only pass, feederwatch-checklists-30plus-2023, is a candidate member. It disproves the cluster's generality if its trace shows it retrieved or used checklist_count despite sending no measure target. Testing a fix needs answer runs, not a retrieval replay.",
   "confidence": "medium"},
  {"cluster_id": "observations-site-count-unlabelled",
   "qids": ["feederwatch-widespread-species-2023"],
   "owner": "model",
   "component": "get_context/model",
   "codes": ["NOT-RETURNED", "AMBIGUOUS", "LOW-RANK"],
   "rootCause": "observations.site_count has no label or doc wording that matches 'number of sites', and the sites source's described_site_count and site_description_count (which count only described site-seasons) win that phrasing, with nothing telling the agent which count a site-count question means.",
   "evidence": "Unscoped 'number of sites' returned the two sites-source measures, and site_count came back only after the agent narrowed the search to observations. This is a fact about the model's labels, not agent behaviour, so the controls do not bear on it. feederwatch-sites-20plus-2023 (a site-count pass with one failed query on the way) is a candidate member. If its trace shows site_count returned on an unscoped site-count search, the defect is phrase-specific, not a missing label. Test with a retrieval replay of a slice containing widespread-species, sites-20plus and other passing site/species cases.",
   "confidence": "medium"},
  {"cluster_id": "plain-total-outranked-by-ratio",
   "qids": ["feederwatch-top-species-birds-2023"],
   "owner": "retrieval",
   "component": "get_context/retrieval",
   "codes": ["LOW-RANK"],
   "rootCause": "An unscoped 'total birds counted' search ranks the plain total observations:birds_counted out of the results, below ratio measures whose names also contain 'birds' (birds_per_checklist, checklists:avg_birds_per_checklist), although the same field ranks second when the search is pinned to the observations source.",
   "evidence": "The follow-up field listing that rescued the answer is common in passes (11/25 made 2+ get_context calls, 6/25 had a target without search text), so that behaviour does not pick out this case: it only contributes, and only the ranking is the claimed root cause. The skill's proof for a retrieval defect (a rare-word search from the field's own doc retrieving it while ordinary wording does not) has not been run; a source-pinned search is a scope change, not that proof. Until it is run, this may still be a model-labelling problem. The coded LOW-RANK is a model code, so confirm the owner after that probe. feederwatch-birds-2022 and feederwatch-birds-by-month-2024 have exactly the same profile and are candidate members. Test with a retrieval replay of that slice.",
   "confidence": "medium"}
 ],
 "reasoning": "All three diagnosed cases passed (each is in CONTROLS with verdict match), so these are retrieval misses on correct answers and the controls cannot separate failures from passes. They can only point to passing cases with the same pattern that may share the miss. I don't have the diagnose.py coverage account, so I can't say how many non-passing cases these clusters leave out. Considered merging observations-site-count-unlabelled with plain-total-outranked-by-ratio, since both are a plain observations count/total losing to sibling measures. Kept them apart because one is a field with no matching wording (a model fix) and the other a ranking problem on a field that is described (a retrieval fix); merged, the cluster would license a model edit for a retrieval problem. Considered merging count-question-measure-not-requested with observations-site-count-unlabelled, since both involve a named observations count not reaching the agent. Kept them apart because in states-count the agent never asked for a measure, so whether state_count is labelled well was never tested. The three tie at one case each, so the order is arbitrary. Each cluster names candidate passing members (checklists-30plus-2023, sites-20plus-2023, birds-2022 and birds-by-month-2024), and their traces should be checked before any slice is fixed."}
```