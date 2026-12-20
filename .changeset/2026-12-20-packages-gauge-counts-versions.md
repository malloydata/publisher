---
"@malloy-publisher/server": patch
---

`publisher_packages{state="serving"}` counts published versions

**[fix] The `publisher_packages` gauge reports the packages a server is serving.** Every package published from a location, whether by `POST .../packages` or from the config file, is an immutable version, and the gauge counted only unversioned copies, so `state="serving"` read 0 on a server serving packages. It now counts each compiled copy in memory, as `/status` lists them: each unversioned copy and each loaded version, so two loaded versions of one package count as two. The metric's name, labels and description are unchanged. **What to do:** nothing; a dashboard or alert on this gauge reads real values after the upgrade.

Covers #2752
