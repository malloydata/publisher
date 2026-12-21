---
"@malloy-publisher/server": patch
---

An S3 package location that lists nothing no longer clears the package folder first

Fetching a package from an `s3://` prefix that holds no objects (empty, or mistyped) cleared the
target folder before it refused. It now refuses first, as a `gs://` location already did, so the
folder keeps what it held. The refusal and its message are unchanged. Nothing to do.
