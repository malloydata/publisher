---
"@malloy-publisher/server": patch
---

The search index is ready when a package starts to serve, if nothing it needs is missing (#3554)

- **After a restart, the first search has the full answer.** Before, it answered `indexing` with no results until a build had run, even over an unchanged package. The same holds for a new version whose texts are all stored.
- **A restart is ready later,** by about 0.2 seconds for each medium-sized package, because the server makes every package's index first. If it holds many packages, raise the time your platform allows for a start (on Kubernetes, `failureThreshold` times `periodSeconds` of the `startupProbe`) before you upgrade.
- **A search or a status read no longer starts a build.** The server looks once a minute for what is due: a failed build to try again, a credential that arrived, an embedding address that moved, and `#(index)` values to read again.
- **A dimension that cannot be read no longer holds up a restart.** The index serves without its values, and the read is tried again behind it.
- **When the embedding provider's address moves,** a search answers `indexing` until the vectors are made there, and no longer ranks with vectors of the two addresses.
- **Values are still read again only for a package that somebody searched,** so an idle server keeps no database awake. After a restart, what came due meanwhile is read once.
