---
"@malloy-publisher/server": minor
---

A published version's input contract is enforced: a drifted input refuses its sources, whole, and the rest serves

**Breaking.** A published version compiles against its stored contract, and an input (a table it reads) whose binding check fails is bound to the refusal provider: the sources that read it, and everything that extends, joins or queries them, answer `409 SOURCE_REFUSED` with the finding, while the rest of the version serves ([docs/inputs.md](docs/inputs.md#5-serving-and-refusal)). The source answers again, with no reload, once a check passes. On 0.24.x such a version failed to compile the file that read the input, or compiled the changed column. An `#(extract)` whose origin cannot be described now refuses only its readers; its file compiles from the contract and the rest serves (F-58). **What to do:** read `/status` `inputFindings` before upgrading; each error finding there refuses its sources. `refuseOnDrift=false` is observe mode: the check only reports.

**[api] New.** `409 SOURCE_REFUSED` with `finding`; `424 INPUTS_REFUSED` with `inputFindings` for a strict publish whose inputs fail; `POST …/packages?strict=`; `GET …/versions/{v}/inputs`; `POST …/versions/{v}/checks` (`mode: refused`; `gates` answers 400 in this release); `/status` `degraded`; `PackageInput.verdict`, and `reason` values `refused` and `healed`; `LoadFinding.cause` `contract`; codes `load-contract-unreadable`, `load-check-incomplete`, `load-nothing-servable`.

**New settings.** `refuseOnDrift` (`PUBLISHER_REFUSE_ON_DRIFT`, `--refuse-on-drift`, on) and `strictPublish` (`PUBLISHER_STRICT_PUBLISH`, `--strict-publish`, on). See [docs/configuration.md](docs/configuration.md).

**New metrics.** `publisher_source_refused_total`, `publisher_input_refused_handles`, `publisher_input_check_duration_seconds`, `publisher_input_check_incomplete_total`.

**Also.** A contract that cannot be read is no longer captured again on its own (`load-contract-unreadable`). A check that cannot finish keeps each input's verdict (`load-check-incomplete`). A contract's native types must read as type names. A deleted version's contract is never written back. A failed manifest bind that named a contract location no longer leaves a copy compiled against it. A table() and a virtual() read of one handle are each checked. DuckDB 2.0's `"NULL"` type compares as `INTEGER`. A capture load is admitted under memory pressure like any load. See [docs/upgrading-to-0.25.md](docs/upgrading-to-0.25.md).
