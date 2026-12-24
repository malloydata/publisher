---
"@malloy-publisher/server": patch
---

An S3 or GCS package folder holding an object named like another's folder is refused with a 400

**[fix] A folder location whose objects include both `pkg/data` and `pkg/data/x.csv` answers `400` naming both objects, before any download.** One object would be a local file and the other needs that same path as a folder, so the fetch failed partway with a `500 "Unhandled internal error"`. Two objects stored as one local file were already refused this way. **What to do:** rename or remove one of the two objects.
