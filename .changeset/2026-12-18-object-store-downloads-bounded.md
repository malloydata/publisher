---
"@malloy-publisher/server": patch
---

A `gs://` or `s3://` package archive is capped at 2 GiB, and a GCS package is streamed to disk

**[fix] A `.zip` package location on GCS or S3 over 2 GiB is refused with a `413`, as an https archive already was, and a GCS download no longer holds whole objects in memory.** A GCS fetch read each object, and a `.zip` whole, into memory before writing it, up to eight objects at once, so a large package could exhaust the server's memory; it now streams each object to disk. An S3 `.zip` already streamed but had no size bound. The extract limits (8 GiB and 100,000 entries) are unchanged. **What to do:** nothing, unless a package archive is over 2 GiB; split it, or serve it as a folder. See [docs/packages.md](docs/packages.md).
