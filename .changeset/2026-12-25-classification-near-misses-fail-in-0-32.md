---
"@malloy-publisher/server": patch
---

Warnings about a misspelled classification annotation name the right release

A near miss of `#(classification)` or `#(carries)`, one of the two where nothing reads it, and a word that only says what class a field is (`#(pii)`, `#(phi)`, `#(sensitive)`, `#(confidential)`, `#(classified)`, `#(classify)`) still only warn in 0.31.0. Their warnings said that 0.31.0 fails the load on them; they now say 0.32.0. A near miss of a route that governs neither access nor classification (`#(docs)`) now says that 0.32.0, not 0.31.0, refuses a new publish with it.

Nothing changes for a note about access: 0.31.0 fails the load on a near miss of `#(authorize)`, `#(access_filter)` or `#(secure)`, on one of the three where nothing reads it, and on a word such as `#(private)`, `#(row_filter)` or `#(mask)`, in versions already published too. Correct these first: the warnings that name 0.31.0 and have `annotation-access-near-miss` in `codes` are the ones. They are now in the [deprecation register](docs/deprecations.md) as `access-word-near-miss`.

An ordinary word that is two letters away from `secure`, such as `#(score)`, `#(secret)` or `#(sure)`, no longer warns as one: 0.31.0 loads it.
