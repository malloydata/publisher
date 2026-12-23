---
section: authors
breaking: no
situation: `#(secure)`, `#(authorize)`, `#(access_filter)`, `#(classification)` or `#(carries)` written where annotations of its kind do not go: inside a query, on its output, before a `run:` statement or on a `type:`
before: `annotation-near-miss` is for a route that is misspelled
after: what fails the load still does; the rest warns as `annotation-near-miss`, with `annotation-access-near-miss` after it in `codes`, and names the place to put it; the package still loads. 0.31.0 fails the load on them, versions already published included
action: move the annotation to the place the warning names, or remove it, and publish a new version
check: Find packages with a warning whose `codes` hold `annotation-access-near-miss`
---
