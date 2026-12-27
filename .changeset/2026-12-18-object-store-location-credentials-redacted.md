---
"@malloy-publisher/server": patch
---

An error or log line that names a gs://, s3:// or other non-https location no longer repeats its userinfo, query or fragment

When a package, build manifest or input contract location carried a credential after a `?`, a `#` or in its userinfo, an error that named it repeated it whole. That included "nothing is there" for an empty GCS or S3 prefix, a failed download, a refused manifest bind, an unreadable contract, a folder whose objects collide, and a PATCH refused for a package installed from a location. Every such message, and every `location`, `manifestLocation`, `sourceLocation` or `contractLocation` field of a log line, now names the location without them, whatever its scheme. A published version still records a `gs://` or `s3://` key whole, a `?` in it included, so a restore fetches the same object.
