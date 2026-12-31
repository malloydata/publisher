---
"@malloy-publisher/server": patch
---

A publish does less on the server's main thread

A publish read its version file back from disk twice after it wrote it, and a start read the file of each version that it keeps twice. A publish now goes on with the file as it was read back when it was written, and a start reads each file once. Nothing on disk changes, and no route, setting or stored value changes.
