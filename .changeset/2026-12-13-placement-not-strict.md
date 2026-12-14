---
"@malloy-publisher/server": minor
---

A placement is not strict under strictPublish

**[breaking] A versioned publish that carries a `contractLocation` places a version its host already accepted, and is no longer strict under `strictPublish`: it is strict only with `strict=true`.** Before, on a worker with no row for the version, a drifted input refused the whole version `424 INPUTS_REFUSED` there, while workers already holding it served it degraded. A publish with no `contractLocation` keeps the setting. See [docs/inputs.md](docs/inputs.md).
