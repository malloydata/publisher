---
"@malloy-publisher/server": patch
---

Trace spans mask credentials in recorded error messages, as logs already do

When an operation inside a trace span fails, the span's status message and its recorded exception (message and stack trace) now pass through the same credential masking a log line does, so the password in a connection string, or a `password=` value, in a database driver's error reaches the trace collector masked. An error's `code` is still recorded as its exception type. The error itself is rethrown unchanged, so responses and logs are as before.
