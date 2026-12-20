---
"@malloy-publisher/server": patch
---

A gate written in a query stage or before `run:` is refused at load

An `#(authorize)` or `#(access_filter)` written inside a view's or query's stages (before `group_by:`, `nest:` and the other stage statements) or before a `run:` statement is never read: a gate applies only on a `source:` statement. Such a package loaded with no finding. It now fails the load with a 400, one line per note naming the file and line, coded `authorize-misplaced` or `access-filter-misplaced`, as a gate on a field, a view or a named query already fails: `model.malloy line 6: `#(authorize)`is written in a query stage (before`group_by:`), where a gate is never read; write it on the `source:` statement it is for, or remove it. [authorize-misplaced]`. Move the gate onto the `source:` statement it is for. `compile_model` at `file` and `package` scope reports the same. See `docs/annotation-reference.md` (Placement).
