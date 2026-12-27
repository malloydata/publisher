---
"@malloy-publisher/server": minor
---

A GCS or S3 package folder is matched by whole path segments

**[breaking] `gs://bucket/sales` and `s3://bucket/sales` no longer read `sales-old/…`.** A folder location was matched as a raw key prefix. A sibling whose name began with the same characters was therefore listed too, and its objects were written into the package with those characters stripped (`sales-old/stale.malloy` became `-old/stale.malloy`). A folder now holds only the objects under its whole path, `sales/…`. A location of a whole bucket (`gs://bucket`) still reads every object.

**Who is affected:** anyone whose package relied on a sibling folder's objects, such as `sales-old/…`, being merged into `sales`. **What to do:** move those files under the folder, or point the location at the folder that holds them. See docs/upgrading-to-0.27.md, section 3.

Covers #2644
