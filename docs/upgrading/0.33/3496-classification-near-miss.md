---
section: authors
breaking: yes
situation: An annotation that is a near miss of `#(classification)` or `#(carries)`, one of the two written where nothing reads it (on a view's output, inside a query, before a `run:` statement or on a `type:`), or a word such as `#(pii)`, `#(phi)`, `#(sensitive)` or `#(confidential)`. A word within a letter or two counts, whatever it means: `#(carrier)` and `#(clarification)` do
before: the package loads, with `annotation-access-near-miss` in a warning's `codes`
after: the publish and the load fail with `annotation-access-near-miss`, versions already published included. The error names the line and the annotation to write. From the first start on 0.33.0 such a version answers 400 with the message, and `loadErrors` in `GET /api/v0/status` lists it. The package's other versions answer as before
action: write the annotation the warning names, in the place it names, or put the tool's name in one another tool reads (`#(acme/pii)`, `#(acme/carrier)`), and publish a new version before you upgrade. A caller that names the old `versionId` moves to the new version, since the old one cannot be repaired: archive or delete it, after moving `latest` if it is the old one
check: On 0.32.x, find packages with a warning whose `codes` hold `annotation-access-near-miss`. `--check --check-fail-on-warnings` fails on them.
---
