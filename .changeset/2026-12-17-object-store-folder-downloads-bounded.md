---
"@malloy-publisher/server": patch
---

A GCS or S3 package folder downloads a bounded number of objects at once

**[fix] A large GCS or S3 package folder no longer fails with `EMFILE`.** A folder fetch started every object's download at once, and each download held a response body and an open file. A folder with more objects than the process may hold file descriptors for could therefore fail. The fetch now transfers at most 8 objects at a time, and the first failure still stops the rest.

**What to do:** nothing.

Covers #2643
