---
"@malloy-publisher/server": patch
---

The served copy restores a renamed date it stores as a timestamp

A `#(materialize)` source whose trailing extend renames a grouped date (`group_by: d is ts::date`, then `rename: on_day is d`) made the served copy fail to compile, so every source in that model answered live with `served_copy_not_served`. The copy now restores the column before giving the old name back, and the model's sources are served from their tables.
