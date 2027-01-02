---
section: operators
breaking: no
situation: A version whose SQL uses `~` (or `!~`, `~*`, `!~*`) on a MotherDuck connection that does not accept the setting that makes the operator match the whole text, so the check of that input never finishes
before: the `load-check-incomplete` finding in `/status` says `did not finish: the database gave an error, or its catalog does not list the input's columns`
after: the same finding says that the connection refuses the match and what to write in its place (`regexp_full_match(text, pattern)` for the whole text, `regexp_matches(text, pattern)` for a part), and to publish a new version. Its `why` says that no check finishes until then, where it said that the next check may. The code, the severity and the 409 are the same
action: none, unless a host matches on the finding's message
---
