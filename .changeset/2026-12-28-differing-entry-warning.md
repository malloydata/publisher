---
"@malloy-publisher/server": patch
---

Each start warns of a connection or storage destination stored as two copies that differ

Such an entry was changed by 0.26.1 or earlier after a rollback from a later release. Nothing changes in this release: the server uses the copy that 0.26.2 or later wrote, the one its API answers with. 0.32.0 uses the other copy, unless a secret is missing from it. If the log says that an entry "is stored as two copies that differ", check the entry over the API and send it again with its secrets, corrected or as it is. That stores one copy, and the warning ends, also when the entry sent equals the one in use. The warning names the environment and the entry, and no value.
