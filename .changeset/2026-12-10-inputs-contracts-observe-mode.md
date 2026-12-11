---
"@malloy-publisher/server": patch
---

A published version keeps a contract of what it reads, compiles against it, and reports drift (nothing refused yet)

**[api] New, additive fields.** A publish (`POST …/packages` with a `location`) and its dry run answer `inferredContracts` (each table and `.sql()` source the version reads, with the columns it depends on: Malloy type, number kind, native type), `inputs` (one row per input: what it resolved to, why, and its contract's origin) and, when the load captured the contract, `contract` (both forms: the generated `contracts.malloy` and the machine form). A publish body, the manifest bind body (`PUT …/versions/{v}/manifest`) and a reload (`GET …?reload=true`) accept `contractLocation`, where a host keeps the contract; `GET …?reload=true&strict=true` is the one-time capture load of a version with no contract. `/status` gains `inputFindings`. No existing field changes.

**What you will notice.** A published version's first load captures its contract (standalone, into `publisher.db`, a new `version_contracts` table) and later loads compile against it rather than fetching table schemas, exactly as the capturing load compiled. Each later load also checks every input against its contract and reports what changed (`load-type-field-missing`, `load-type-field-mismatch`, `load-type-field-widened`, `load-type-field-precision`, `load-table-missing`, `load-table-unreadable`, `load-connection-unavailable`, `load-contract-large`) on `/status` and the load's answer. **In this release the findings are reported only: nothing is refused and nothing changes what is served.** A change in the warehouse after capture no longer reaches the compile, so a column dropped since capture fails at the warehouse rather than as a compile error, and its finding says so. **What to do:** nothing; watch `/status` `inputFindings`. See [docs/inputs.md](docs/inputs.md).

**New setting: `contractLargeColumns`** (`PUBLISHER_CONTRACT_LARGE_COLUMNS`, `--contract-large-columns`, default 5000): the column count above which a version's inferred contract warns `load-contract-large`. See [docs/configuration.md](docs/configuration.md).
