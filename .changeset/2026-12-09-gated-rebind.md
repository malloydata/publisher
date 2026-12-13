---
"@malloy-publisher/server": patch
---

A manifest bind or a run's commit serves only the model text the load checks passed

**[fix] Binds and commits load through the same checks as a reload.** A manifest bind (a `manifestLocation` PATCH, a host's bind, a store restore) and a materialization run's commit recompile the package's models against the new tables. When the package's files had changed on disk since it loaded, for example a watch-mode save, that recompile used to serve the new files without the checks a reload runs on them (invalid annotations, author SQL, `#(carries)` and the other load checks). It now serves only the files that load checked: when they changed since, the bind keeps the models that serve, binds the new tables to them, and the package's build plan and discovery stay those models' own. A reload of the package, which runs the checks, is what serves the changed files, and watch mode runs one on every save. A save the checks refuse stays refused, and the package stays reported stale until a save passes them.
