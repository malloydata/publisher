---
"@malloy-publisher/server": patch
---

The start warning about two environments whose names differ only in letter case says what happens

`store_environment_name_case_variant` said that 0.31.0 refuses to start with such a pair. No release does. It now says when both are served, when the start can fail with `store_rows_missing`, and how to clear the pair: where the file system tells the names apart, a delete of one is enough.
