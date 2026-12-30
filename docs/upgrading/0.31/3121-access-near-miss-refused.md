---
section: authors
breaking: yes
situation: An annotation that is a near miss of `#(authorize)`, `#(access_filter)` or `#(secure)`, one of these three written where nothing reads it (inside a query, on its output, before a `run:` statement or on a `type:`), or a word such as `#(private)`, `#(restricted)`, `#(mask)` or `#(row_filter)`
before: the package loads, with `annotation-access-near-miss` in a warning's `codes`
after: the publish and the load fail with `annotation-access-near-miss`, versions already published included. The error names the line and the annotation to write. The same with `#(classification)` or `#(carries)`, and a word such as `#(pii)`, still warns until 0.33.0. So do the older ways to write a given's helper text, and `#(markdown)` on a source, a query or a given; `#(agent-hidden)` warns until 1.0.0 (all moved from 0.32.0)
action: write the annotation the error names, in the place it names, or put the tool's name in one another tool reads (`#(acme/private)`), and publish a new version before you upgrade. A caller that names the old `versionId` moves to the new version, since the old one cannot be repaired
check: On 0.30.x, find packages with a warning whose `codes` hold `annotation-access-near-miss`. `--check --check-fail-on-warnings` fails on them.
---
