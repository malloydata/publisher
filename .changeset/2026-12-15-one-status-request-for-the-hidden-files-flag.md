---
"@malloy-publisher/sdk": patch
"@malloy-publisher/app": patch
---

The Console reads `/status` once on first load

**[fix] Opening a model or package page sends one `GET /api/v0/status`, not two.** The Console's check for whether the server shows hidden files ran its own `/status` query beside the server provider's, and the second to mount fetched it again. It now reads the answer from the server provider, which `useServer()` exposes as `hiddenFilesAccepted`. **What to do:** nothing.
