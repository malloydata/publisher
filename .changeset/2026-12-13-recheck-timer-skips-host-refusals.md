---
"@malloy-publisher/server": patch
---

The timed re-check of a refused table no longer follows a refusal a host pushed

**Who is affected:** servers behind a host that pushes binding records (`PUT …/versions/{v}/inputs`, or a placement's or manifest bind's `bindingRecord`). Since the timed re-check of refused tables, a host's `load-table-missing` refusal on a version started that version's timer too. The host owns that refusal and every reload whose check did not finish kept it, so the timer reloaded the version, a full recompile, at its 30-minute cap until the host healed it.

- The timer now starts only for a refusal this server's own binding check found. A refusal a host's binding record set starts none, and neither does a reload that keeps it.
- A handle refused by both keeps its timer while the server's own finding stands; once the server's check passes, the timer stops. A host's heal still stops it.
- The query-time re-check and `POST …/versions/{v}/checks` are unchanged.

No setting, route or field is added. See [docs/inputs.md](docs/inputs.md#4-the-binding-check).
