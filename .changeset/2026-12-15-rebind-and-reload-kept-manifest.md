---
"@malloy-publisher/server": patch
---

No reclaim during a rebind's window; a reload binds the kept manifest

A manifest bind of a version that is not loaded writes the new `manifestPath` before the version loads and binds it. Until that bind settles, the version's previous manifest now stays registered, so no reclaim or caller drop in that window takes a table only the previous manifest names, which a failed bind would point back at.

A reload of a package installed from a location binds only the manifest the package bound before the reload, or none when a PATCH cleared it, before the reload commits. Before, it bound the downloaded publisher.json's `manifestLocation` first, so a reload's deadline judged the wrong bind, and a PATCH that cleared the manifest was undone. See [docs/upgrading-to-0.26.md](docs/upgrading-to-0.26.md).
