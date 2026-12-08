---
"@malloy-publisher/server": patch
---

A finding of an extract's origin state refuses that extract alone, never the package's load

With no generation bound at an extract's address, a finding that comes from the origin's state (`extract-origin-incompatible`, `extract-type-unmapped`, `extract-numeric-unconstrained`, `extract-collation-unacknowledged`, `extract-collation-unsupported`, `extract-watermark-unsupported`) used to fail the whole package's load. Now it refuses that extract alone, as an unreachable origin (`extract-origin-unreachable`) already did: its readers answer 409 `EXTRACT_REFUSED`, `/status` and `get_status` report it `refused` with its `finding`, and the package's other sources load and serve. This holds for a hand-written `#(extract)` and for a retired `storage=` declaration rewritten into one, including a column an access gate reads in another file. An extract refused for what its origin holds is not built until a load no longer finds it.

A finding from the author's text or the configuration (`extract-not-query`, `extract-invalid`, `extract-raw-sql`, `extract-destination-unconfigured`, `extract-origin-unconfigured`, and the rest) still fails the load, and an extract with a generation bound keeps serving it, warned, as before. See docs/extracts.md, "Findings".
