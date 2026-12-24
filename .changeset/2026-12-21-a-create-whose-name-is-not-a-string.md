---
"@malloy-publisher/server": patch
---

An environment create whose name is not a string answers 400 with the logs environment on

**[fix] `POST /api/v0/environments` with a `name` that is not a string answers 400 `Invalid package name`, as a dry run and as the write, while `PUBLISHER_LOGS_ENABLED` is on.** The check that keeps the built-in `logs` name read the name as a string, so a number or an object in its place failed that check with a 500 before the name rule could refuse it. With logs off, the 400 was already the answer. **What to do:** nothing.
