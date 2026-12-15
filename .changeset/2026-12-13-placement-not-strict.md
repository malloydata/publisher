---
"@malloy-publisher/server": patch
---

A placement is not strict under strictPublish

A versioned publish that carries a `contractLocation` places a version its host already accepted, and is no longer strict under the `strictPublish` setting: it is strict only with `strict=true`. Before, on a worker with no row for the version (a replacement or scale-out replica), a drifted input refused the whole version `424 INPUTS_REFUSED` there, while the workers already holding it served it degraded. A publish with no `contractLocation` keeps the setting. See [docs/inputs.md](docs/inputs.md) and [docs/upgrading-to-0.25.md](docs/upgrading-to-0.25.md#a-placement-is-not-strict-under-strictpublish-0251).
