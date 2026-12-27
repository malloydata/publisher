---
"@malloy-publisher/server": patch
---

A version whose load beside another failed says so on `/status`

A version loaded apart from its cached copy (a bind that loads it first) while another load of it was in flight did not record that load's failure, so if the load in flight then ended without a verdict of its own (the database busy, say), `/status` gave no reason the version was not loaded. The failure is now reported as the version's `notLoadedReason` while the other load runs, and stays if that load ends without one.
