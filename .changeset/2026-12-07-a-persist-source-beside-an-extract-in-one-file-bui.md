---
"@malloy-publisher/server": patch
---

A `#@ persist` source in the same file as an extract builds

A model file that declares an extract, by `#(extract)` or by a `storage=` declaration the load rewrites into one, and also declares a `#@ persist` source (bare, or with `name=`), now builds both in one run. Before, every run of such a package failed: the `#@ persist` source was in the package's build plan but not in the run's, so its instruction failed `instruction_unresolved` ("No source in the package's build plan resolves the instruction…") and the run built nothing, the extract included. Moving the `#@ persist` source into a file of its own worked around it. A `#(materialize)` source beside an extract was not affected.
