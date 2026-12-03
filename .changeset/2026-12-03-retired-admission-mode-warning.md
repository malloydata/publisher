---
"@malloy-publisher/server": patch
---

A retired `materialize.admissionMode` is warned about at startup

**[fix] Setting `materialize.admissionMode` now logs the retired-setting warning at startup (pre-existing, 0.18.0 to 0.18.10).** 0.18.0 removed the setting and its `probe` and `shadow` modes but left it off the retired list. So `PUBLISHER_MATERIALIZE_ADMISSION_MODE` and `PUBLISHER_ADMISSION_MODE` were ignored without a word, and its flag and file key were warned about only as unknown. It now says that the setting is retired, and that read admission always looks up the facts the load, the bind and the build recorded. Nothing else changes.
