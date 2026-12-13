---
"@malloy-publisher/server": minor
---

Every stored table's manifest entry carries `dataAsOf`

**[feature] Every database entry a run builds now carries `dataAsOf`, whether or not its table declares a `freshness.window`.** It is the start of the run that built or last refreshed the table, or the oldest stored table that build read. A carried entry keeps its own. A host-orchestrated run stamps it too, and still leaves the window and fallback to the host. An extract over a stored table measures its own `dataAsOf` from this value. Before, the entry carried it only when the table declared a window, or when an extract read it in the same run. So an extract over a table built in an earlier run, and unchanged since, could not build. This is additive output.

**Upgrade note.**
- **Tables built before this release.** A stored table built by an earlier release has no `dataAsOf` on its entry. An extract over it fails its build with a message to rebuild the table, until that table is built again once (a reseed, or any change that rebuilds it).
- **Hosts.** A host that echoes entries in a `referenceManifest` or a bound manifest must echo `dataAsOf` unchanged. Without it, an extract over that table fails its build.

See [docs/extracts.md](https://github.com/malloydata/publisher/blob/main/docs/extracts.md).
