---
"@malloy-publisher/server": patch
---

A build that reached its commit no longer drops its own tables

A materialization run that is stopped once it has reached its commit no longer cleans up its own tables. Deleting the package cleans them up, as it does every other run's. There is nothing to do on upgrade.
