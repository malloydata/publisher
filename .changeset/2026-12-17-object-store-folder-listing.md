---
"@malloy-publisher/server": patch
---

An S3 package folder past 1,000 objects is fetched whole, and a `gs://` `.zip` location downloads only the archive it names

**[fix] An S3 package folder of more than 1,000 objects is staged whole.** The fetch read only the first page of the folder's listing. A larger folder was therefore staged only partly, with no error. The fetch now follows the listing to its end.

**[fix] A `gs://…/sales.zip` location no longer also downloads `sales.zip.bak`.** Every object whose key began with the archive's key was written to one archive path at once. Now only the object the location names is downloaded.

**What to do:** nothing.

Covers #2644
