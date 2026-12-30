---
section: authors
breaking: no
situation: An annotation that is a word such as `#(private)`, `#(restricted)`, `#(mask)` or `#(row_filter)`, or a near miss of `#(authorize)`, `#(access_filter)`, `#(secure)`, `#(classification)` or `#(carries)`
before: a near miss warns `annotation-near-miss`
after: each warns `annotation-near-miss`, with `annotation-access-near-miss` after it in the warning's `codes` and the annotation to use; the package still loads. 0.31.0 is planned to fail the load on one about access, and 0.33.0 (moved from 0.32.0) on a near miss of `#(classification)` or `#(carries)` or a word such as `#(pii)`, versions already published included
action: write the annotation the warning names, or put the tool's name in one another tool reads (`#(acme/private)`), and publish a new version
check: Find packages with a warning whose `codes` hold `annotation-access-near-miss`. `--check --check-fail-on-warnings` fails on them.
---
