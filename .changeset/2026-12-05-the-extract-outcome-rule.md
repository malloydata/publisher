---
"@malloy-publisher/server": minor
---

One outcome rule for extract findings, decided at load, standalone and hosted alike

**[breaking] A hand-written `#(extract)` whose finding comes from the author's text or the configuration now fails the package's load, as a generated extract already did.** That covers `extract-caller-dependent`, `extract-key-not-output`, `extract-table-unqualified`, `extract-file-outside-package`, `extract-connection-identity-incomplete` and `extract-origin-unsupported`: each is reported as a `<file>:<line>: [<code>] <message>` line in the package's load error. Before, such an extract was refused alone and its readers failed 409 `EXTRACT_REFUSED`.

A finding of the origin's state (`extract-type-unmapped`, `extract-numeric-unconstrained`, `extract-collation-unacknowledged`, `extract-collation-unsupported`, `extract-watermark-unsupported`, `extract-origin-incompatible`) fails the load when no generation is bound at the extract's address. With one bound, the extract keeps serving it with a warning and its builds fail, as before; `extract-watermark-unsupported` now holds this way too. An origin that cannot be reached (`extract-origin-unreachable`) never fails the load: with nothing bound, that extract alone is refused (409 `EXTRACT_REFUSED`). The rule is the same on a standalone server, whose bound generations come from its own run store, and on a host, whose come from its manifest. `/status` now reports an extract held this way as `bound` with its `finding` set, where it said `refused`. The host rule that rejected a publish carrying a refusal with an empty `fix` is no longer part of the contract.

**Who is affected:** packages whose hand-written extracts were refused at load for one of those reasons. **What to do:** fix the line the load error names; see docs/extracts.md, "Findings".
