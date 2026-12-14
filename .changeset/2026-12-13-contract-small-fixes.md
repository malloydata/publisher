---
"@malloy-publisher/server": minor
---

Input contracts and stored tables: fewer spurious refusals, reasons on two 400/409s, and a retried contract read

- **A stored table is held to its column contract by the inputs' rule.** A column that reads now as a synonym of its recorded type (`INT8` for `BIGINT`, `character varying` for `text`), a lossless widening of it (reported as the warning `load-type-field-widened`), or, off Postgres, a collation in another case, holds as built. Before, it was `incompatible` (`column_retyped`, `collation_changed`), withdrawn and rebuilt. See [docs/materialization.md](https://github.com/malloydata/publisher/blob/main/docs/materialization.md#the-column-contract-and-what-a-bind-checks).
- **A retried binding-record push is answered 200.** `PUT …/versions/{v}/inputs` with the record already applied, at its generation, changes nothing and answers 200 where it answered `409 INPUTS_GENERATION_STALE`, so a host whose answer was lost does not retry forever. Another record at that generation, or a lower generation, is still a 409.
- **An out-of-roots `contractLocation` has a reason.** A location outside the package storage and every `contractLocationRoots` root, or with a `.`/`..` segment, percent-encoding or a control character, answers `400 CONTRACT_LOCATION_NOT_ALLOWED` where it answered a 400 with no reason. A location recorded earlier that the roots no longer admit still compiles live, and its `load-contract-unreadable` warning now says the roots no longer admit it.
- **A superseded compile's 409 has a reason.** A load that newer binding records superseded three times in a row answers `409 COMPILE_SUPERSEDED`, transient: send the request again.
