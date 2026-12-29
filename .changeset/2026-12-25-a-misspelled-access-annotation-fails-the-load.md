---
"@malloy-publisher/server": minor
---

A misspelled access annotation fails the load

**[breaking] An annotation that its author may take for an access rule, and that Publisher does not read as one, now fails the publish and the load, for versions already published too.** It loaded with a warning in 0.30.x. The error has the code `annotation-access-near-miss` and names the file, the line, what was written and what to write. Three kinds fail:

- a near miss of `#(authorize)`, `#(access_filter)` or `#(secure)`: `#(authorizes)`, `#(Secure)`, `#(secure)x`;
- one of those three, spelled right or not, where nothing reads it: on a query's output, on a `run:` statement, inside a query or on a `type:`;
- a word that sounds like an access rule, as `#(word)` or `##(word)`: `access`, `allow`, `auth`, `authorization`, `authorized`, `authz`, `deny`, `mask`, `masked`, `permission`, `permissions`, `private`, `protected`, `redact`, `restrict`, `restricted`, `rls`, `row_access`, `row_filter`, `row_level_security`, `secured` or `security`.

**Before you upgrade,** find the packages with a warning whose `codes` hold `annotation-access-near-miss` on 0.30.x. Write the annotation the warning names, or put the tool's name in one another tool reads (`#(acme/private)`), and publish a new version. A caller that names the old `versionId` moves to the new one, since a published version cannot be repaired.

A near miss of `#(classification)` or `#(carries)`, and a word that only says what class a field is (`#(pii)`, `#(phi)`, `#(sensitive)`, `#(confidential)`, `#(classified)`, `#(classify)`), still warn. 0.32.0 fails the load on them.

A near miss of any other annotation (`#(docs)`), `#(agent-hidden)`, the older ways to write a given's helper text, and `#(markdown)` on a source, a query or a given still warn too. 0.32.0 refuses a new publish with them, and a version already published keeps loading.
