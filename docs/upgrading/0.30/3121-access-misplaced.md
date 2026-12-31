---
section: authors
breaking: no
situation: `#(secure)`, `#(authorize)`, `#(access_filter)`, `#(classification)` or `#(carries)` written where annotations of its kind do not go: inside a query, on its output, before a `run:` statement or on a `type:`
before: `annotation-near-miss` is for a route that is misspelled
after: what fails the load still does; the rest warns as `annotation-near-miss`, with `annotation-access-near-miss` after it in `codes`, and names the place to put it; the package still loads. 0.31.0 is planned to fail the load on the first three, and 0.33.0 (moved from 0.32.0) on `#(classification)` and `#(carries)`, versions already published included
action: move the annotation to the place the warning names, since it has no effect where it stands, and publish a new version. Remove it only if nothing there needs it
---
