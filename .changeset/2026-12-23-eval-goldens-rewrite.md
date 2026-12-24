---
"@malloy-publisher/server": patch
---

Eval skills: write the goldens of an existing question set again

`derive_keys.py --rewrite` has an agent write each golden of a set again, without showing it the old one. The question and the rest of the case stay as they are, no golden is printed, and the work stops at a dollar limit. Each golden is written when its reply arrives, so a run that stopped goes on from there and pays only for what is left.

Fixes:

- The query behind an unanswerable golden runs on the model when it was written on the model. It used to run only on the raw data.
- When such a query returns rows, the script settles it only if the golden holds the same rows. Otherwise the agent that checks goldens reads the rows and decides, which is a paid call. The words written beside the query are no longer read for whether it found anything.
- A convention in `set.json` written as plain text is refused before any paid call. It used to be left out without a word.
- Dates, months and seasons written in another format are no longer counted as different values.
- The agent that checks a golden is told that a limit which cuts between tied rows makes its check unusable.
