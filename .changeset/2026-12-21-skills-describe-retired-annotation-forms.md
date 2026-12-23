---
"@malloy-publisher/skills": patch
---

The materialization and eval skills describe `storage=`, `#@ preaggregate` and `#@ persist` as retired

Each fails the load (`storage-retired`, `preaggregate-retired`, `persist-retired`). The skills no longer call `#@ persist` deprecated, name a load-time rewrite of `storage=`, or teach `#@ persist` as an accepted spelling beside `#(materialize)`.
