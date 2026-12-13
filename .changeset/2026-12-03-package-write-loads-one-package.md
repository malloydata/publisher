---
"@malloy-publisher/server": patch
---

A package write loads one package, and the package list route no longer loads

**[fix] A package `POST` or `PATCH` now reads and syncs only that package's row and loads only that package (pre-existing, 0.18.10 and earlier).** It used to list every registered package to find the one it had written, which built metadata for all of them, loaded any that was not in memory, and could record a load error against a package the request never named. The package list route (`GET .../packages`) no longer loads packages either: a registered package that is not in memory is listed by `name`, `resource` and `status` (`serving: false`) rather than loaded to describe it. Resident packages are listed exactly as before, and a package whose load failed is still left out of the list, reported by its error. The boot still loads every package the database holds, now explicitly instead of through the listing.
