---
"@malloy-publisher/server": patch
---

`compile_model` reports more of what a reload refuses, in the reload's words

- **A gate the load would refuse is named before you save.** `compile_model` still refuses text that declares `#(authorize)` or `#(access_filter)` with a 400, as before. When the gate breaks the grammar the load enforces, such as `#(access_filter) $ROLE = 'coordinator' or state_code in $STATES`, the 400 now starts with the load's own refusal ("a compound boolean (`or`) is not allowed …"), so you can fix it before the save. Before, the 400 only said to save and reload, and in a watched environment the save then left the old model serving.
- **Scope `file` runs the checks the load runs on each compiled model.** A retired route marker such as `#(partition)`, a gated source read inside `sql()`, or an inherited gate the model cannot express used to compile clean at `file` scope and then fail the reload. Each is now an error (or a warning, for what the load only warns of) worded as the reload words it.
- **Not yet covered.** The checks a load runs over the whole built package (a field outside a source's `#(carries)`, author SQL that is not one SELECT, a join inside a query on an array) are reported only by a reload, at both scopes.
