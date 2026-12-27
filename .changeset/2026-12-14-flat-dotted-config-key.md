---
"@malloy-publisher/server": patch
---

A dotted key at the top of publisher.config.json is reported, not silently ignored

**[fix] A config key such as `"admin.allowedHosts": [...]` was neither read nor reported.** A setting's file key is a nested path, so the flat spelling never reached the setting, and the check for keys no setting reads mistook it for the nested one. Startup now warns that a dotted name, at the top of the file or inside a section, is ignored, and shows how to nest it (`{"admin": {"allowedHosts": …}}`). **What to do:** when the warning says to nest a key, nest it as shown.
