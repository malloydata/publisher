---
"@malloy-publisher/server": patch
---

A gate with no condition is refused at load with its line and code

A `#(authorize)` or `#(access_filter)` on a source with nothing after it failed the publish or load with a 500 and no location. It now fails the load with a 400, one line per such note naming the file and line it is on, coded `authorize-invalid` or `access-filter-invalid`, as the load's other refusals of an invalid annotation are: `model.malloy line 2: `#(authorize)` has no condition, so there is nothing to enforce; write the condition after it, such as `#(authorize) $ROLE = 'analyst'`, or remove it. [authorize-invalid]`. Write the condition the gate means, or remove the note. One written anywhere else, on a field, a join line or a `query:`, is still refused as misplaced, as before.
