---
"@malloy-publisher/skills": minor
---

Eval loop: the history model reads stored facts, and the record is 46 tables

The eval loop's history model no longer works facts out a second time in Malloy: each fact is decided by one rule in the loop's scripts, stored on the row of the step that owns it, and read by the history app as stored. The app says every status, reason and label from `rules.json`, so no word list is copied into the model. The record is 46 tables instead of 64: rows of several kinds that are read together share a table, told apart by `from_table`, and `reference/recording.md` lists them.

**What to do:** a record written by an older loop is refused with "start a new record". Start a new local store, or, for a hosted record, delete the record tables and load them again empty. Nothing is converted.
