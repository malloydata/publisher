---
"@malloy-publisher/skills": patch
"@malloy-publisher/server": patch
---

The Malloy analysis guide gives a share of a total that is right on every database

`malloy-analysis` told agents to divide by `sum_window()` for a share of a total. When a record falls in several groups, or a `having:` drops groups, that gives a wrong share with no error. The guide now takes the total from its own query. It also says to escape `%` and `_` in a text match, where they match anything.
