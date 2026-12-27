---
"@malloy-publisher/server": patch
---

A connection that still sets `sessionLimit` is counted as a deprecated use

Each load of a connection that sets the retired `sessionLimit` now counts `publisher_deprecated_usage_total{feature="connection_session_limit"}`, beside the warning it already logged, so a fleet can see who still sends it. The session broker's retirements are now in [docs/deprecations.md](docs/deprecations.md): `/status` `databases`, `pool.lane` and the `pool.cause` values `lane` and `statements` are due in 0.28.0, and `sessionLimit`, `sessions.perDatabase` (and its old names) and `sessions.statementsPerDatabase` stay accepted and ignored until 1.0.0.
