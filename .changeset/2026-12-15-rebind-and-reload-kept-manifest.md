---
"@malloy-publisher/server": minor
---

No reclaim during a rebind's window; a reload binds the kept manifest

A manifest bind of a version that is not loaded writes the new `manifestPath` before the version loads and binds it. Until that bind settles, the version's previous manifest now stays registered, so no reclaim or caller drop in that window takes a table only the previous manifest names, which a failed bind would point back at.

**[breaking] A reload of a package installed from a location binds only the manifest the package bound before the reload, or none when it bound none, before the reload commits.** The downloaded publisher.json's `manifestLocation` (deprecated) is never fetched or bound, so a package that binds no manifest stays unbound even when its location's publisher.json names one or adds one. Before, the reload bound the downloaded file's `manifestLocation` first, so its deadline judged the wrong bind, and a PATCH that cleared the manifest was undone. Bind a manifest with a PATCH or a manifest bind instead. See [docs/upgrading-to-0.26.md](docs/upgrading-to-0.26.md).
