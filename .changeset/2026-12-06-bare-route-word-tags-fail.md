---
"@malloy-publisher/server": minor
---

A bare tag named for a route Publisher owns fails the load

**[breaking] A bare `#` or `##` tag whose first word is a route Publisher owns fails the publish and the load.** `# doc Revenue`, `# materialize name="t"`, `## markdown …`, `# classification "phi.x"`, `# index` and the like are render tags nothing reads, so the annotation did nothing. Each now fails with the route's own `-invalid` code (`doc-invalid`, `materialize-invalid`) and the rewrite, `#(doc) Revenue`. Reserved route words (`test`, `dbt`, `ingest`, `contract`) fail too. `# column`, a tag the Malloy renderer reads, is exempt. **What to do:** write the route in brackets, as the message says. See `docs/packages.md`.
