---
section: authors
breaking: no
situation: `#(secure)`, `#(authorize)`, `#(access_filter)`, `#(classification)` or `#(carries)` written inside a query, on its output or before a `run:` statement, where the annotation is not read
before: `annotation-near-miss` is for a route that is misspelled
after: what fails the load still does; the rest warns as `annotation-near-miss`, with `annotation-access-near-miss` after it in `codes`; the package still loads. 0.31.0 fails the load on them, versions already published included
action: write the annotation where the warning says, or remove it, and publish a new version
check: Find packages with a warning whose `codes` hold `annotation-access-near-miss`
---
