---
"@malloy-publisher/server": minor
---

Two extract declarations that loaded now fail the load

- **An extract whose origin connection is not configured fails the load**, as `extract-origin-unconfigured`, as `extract-destination-unconfigured` does for its destination; before, it loaded and its readers were refused at query time as `extract-origin-unreachable`, the code an outage uses. **What to do:** configure the connection the extract reads, or read the origin through one that is. A configured origin that is down still loads and holds the generation bound at its address.
- **A `#(rollup)` or `#@ preaggregate` inside a hand-written `#(extract)` fails the load**, as `extract-and-stored`, as `#(materialize)` or `#@ persist` beside `#(extract)` already did: the rollup's table would be built over the origin the extract replaces, and no refresh rebuilds it. **What to do:** move the rollup onto a source that reads the extract's target, or drop it.
