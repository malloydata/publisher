---
"@malloy-publisher/server": minor
---

A misspelled classification annotation fails the load

**[breaking] An annotation that its author may take for a class or a limit on classes, and that Publisher does not read as one, now fails the publish and the load, for versions already published too.** It loaded with a warning in 0.32.x, which named 0.33.0. The error has the code `annotation-access-near-miss` and names the file, the line, what was written and what to write. Three kinds fail:

- a near miss of `#(classification)` or `#(carries)`: `#(clasification)`, `#(Classification)`, `#(carry)`;
- one of the two, spelled right or not, where nothing reads it: on a view's output, on a `run:` statement, inside a query or on a `type:`;
- a word that only says what class a field is, as `#(word)` or `##(word)`: `classified`, `classify`, `confidential`, `phi`, `pii` or `sensitive`.

A word within a letter or two of `classification` or `carries` counts as a near miss, whatever it means: `#(carrier)`, `#(carried)` and `#(clarification)` fail too. The name of the tool that reads it, as in `#(acme/carrier)`, makes it that tool's own.

No finding has `annotation-access-near-miss` second in its `codes` any more: it is the `code` of an error.

**Before you upgrade,** find the packages with a warning whose `codes` hold `annotation-access-near-miss` on 0.32.x. Write the annotation the warning names, or put the tool's name in one another tool reads (`#(acme/pii)`), and publish a new version. A caller that names the old `versionId` moves to the new one, since a published version cannot be repaired.
