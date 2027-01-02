---
"@malloy-publisher/server": patch
---

`get_context` names the source that a join points at

Each join in `source_info.joins` now carries `target_source` and `target_model_path`, the `source` and `model_path` of its target's own card, so an agent can go from a join to what it joins without searching for it. Both are absent when the package does not list the target, when the target is hidden from the caller, and when it has no name (a table, a SQL query, or a source extended inside the join). Nothing that is stored changes, so no search index is built again.
