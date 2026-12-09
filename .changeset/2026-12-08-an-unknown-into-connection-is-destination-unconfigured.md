---
"@malloy-publisher/server": patch
---

An `#(extract) into=` naming a connection the environment does not have is `extract-destination-unconfigured`, naming it, and declaration findings are listed structured

An `into=` whose connection the environment does not configure (or is still creating) was refused as `extract-into-invalid`, whose message names no database. It is now `extract-destination-unconfigured`, with a message naming the connection. `extract-into-invalid` is kept for a connection that is not a managed database, and for an `into=` that is not two identifiers.

Every refusal of a package's `#(extract)` declarations now lists its findings structured as `extractFindings` (`code`, `modelPath`, 1-based `line`, `message`, and `connection` where the finding names one: on `extract-destination-unconfigured`, the connection `into=` names), on the 400 that refuses a publish, its dry run or a reload, and on the package's `/status` `loadErrors` entry. See [docs/extracts.md](docs/extracts.md#findings).
