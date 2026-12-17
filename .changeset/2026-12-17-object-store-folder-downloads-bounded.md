---
"@malloy-publisher/server": patch
---

A GCS or S3 package folder downloads a bounded number of objects at once, and a deadline stops a `.zip` extraction

**[fix] A large GCS or S3 package folder no longer fails with `EMFILE`.** A folder fetch started every object's download at once, and each download held a response body and an open file. A folder with more objects than the process may hold file descriptors for could therefore fail. The fetch now transfers at most 8 objects at a time, and the first failure still stops the rest.

**[fix] A publish deadline stops a `.zip` extraction.** Once a publish's deadline has passed, a `gs://`, `s3://`, Azure or local `.zip` package is no longer extracted. If the deadline passes during an extraction, the extraction stops at the next entry and removes what it wrote.

**What to do:** nothing.

Covers #2643
