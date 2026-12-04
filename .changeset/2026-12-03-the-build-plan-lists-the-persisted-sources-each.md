---
"@malloy-publisher/server": patch
---

The build plan lists the persisted sources each dimensional index reads through

**[feature] `BuildPlan.indexes`: for each `#(index)` dimension, the planned sources a run can change its values through.** A host's scheduled refresh can now re-embed only the indexes a run made stale. Before, an index over a live source that reads a stored one (`orders_live is orders extend { … }`) could not be connected to a rebuild of `orders`: the plan's `dependsOn` edges join persisted sources only, and the index's `sqlHash` names its logical definition, so a rebuild beneath it never changes it.

Each entry carries the dimension's `/entities` identity (`modelPath`, `sourceName`, `fieldName`), the two inputs a host derives an index's id from (`sqlHash`, `requiredFilterDimensions`), and `readsSourceEntityIds`. That is the `sourceEntityId` of every planned source whose table the index's queries may read, transitively: through extends, joins at any depth, query stages and `%{}` embeds, on every tier, plus every rollup over a source on that reach. `[]` means no run changes the index. `null` means not known (a `compose()` source on the reach, an upstream whose build is refused or reads a given, a source the plan omitted), so re-embed it after every run. The ids are content addresses, the keys of a run's manifest, though `BuildNode.dependsOn` names sourceIDs. A connection edit's re-derived plan lists the moved addresses.

The field is in the v0 spec (`GET …/packages/{pkg}/build-plan`, and the dry run's `buildPlan`) and the v1 spec (`partitionDimensionNames` in place of `requiredFilterDimensions`, as v1's `IndexFingerprint` names it). [The refresh recipe](docs/materialization.md#re-embedding-dimensional-indexes-after-a-run) says how to read it: union the lists of entries that share one index, only within the plan of the version the run built. This is additive: a plan from an older Publisher has no `indexes`, which means every index is unknown, which is what a host does today. A load records the time it spends under `publisher_package_load_phase_duration_ms{phase="index_upstreams"}`, and each unknown entry on `publisher_index_upstreams_unknown_total` by reason. **What to do:** nothing, unless you run a control plane that re-embeds indexes.

Covers #2190
