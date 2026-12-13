---
"@malloy-publisher/server": patch
---

A stored table name written as SQL is built and dropped under the name serving reads

**[fix] A physical table name that carries quotes, such as `"Sales"."orders"`, is now quoted the same way when a build creates, renames or drops the table as when a query reads it.** Before, the build and the drop route quoted the quote characters again, so they wrote and dropped a different table than the one served. The staging and backup copies of such a table are named inside its last quoted part. Plain dotted names, which are what Publisher and a control plane normally send, are quoted exactly as before.
