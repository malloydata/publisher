---
"@malloy-publisher/server": patch
---

A chained extract sits in a later level of the build graph than the extract it reads

**[fix] In the build plan's `graphs`, an extract is now placed in a level after every level of its graph that holds a source it reads.** Before, every extract went into the graph's first level beside its upstream, so a host that builds a level's sources in parallel could start a chained extract before the extract it reads. `dependsOn` is unchanged, and every persist source stays in the first level, in build order.

**Who is affected:** hosts that read `BuildGraph.nodes` as levels. **What to do:** nothing; a host that follows `dependsOn` already built in the right order. See "The build plan" in docs/extracts.md.
