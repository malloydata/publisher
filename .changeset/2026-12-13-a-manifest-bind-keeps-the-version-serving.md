---
"@malloy-publisher/server": patch
---

A manifest bind naming a `contractLocation` keeps the version serving

A manifest bind (`PUT …/versions/{versionId}/manifest`) that named a `contractLocation` other than the one the served copy loaded with unloaded that copy, and it loaded again only on the next request. A copy that captured its own contract, or loaded it from this server's store, has no location, so every first bind after a publish unloaded every copy, even when the location held the very contract it captured, and `/status` listed the version `loaded: false` until something read it.

Now a copy whose contract equals the one at the location, compared on its inputs alone (when each was captured and the format version do not count), adopts the location in place and serves on, with no load. Any other copy, one whose inputs differ or one with no contract, is loaded against the new contract within the bind, beside the old copy, which serves until the new one takes its place; a load that fails keeps the old copy serving and answers the load's error, with nothing bound. While it loads, the version holds two copies in memory, so under memory back-pressure the bind answers 503 `ADMISSION_REFUSED` with the old copy still serving. A placement naming a location adopts an equal contract the same way. See [docs/inputs.md](docs/inputs.md#2-contracts).
