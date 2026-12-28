---
"@malloy-publisher/server": patch
---

On Windows, a publish tells two files apart by their whole file id

While a publish turns a package's links into copies, it refuses with `PACKAGE_TREE_CHANGED` (409) when a file was replaced by another in the meantime. On Windows two files made one after the other could look like the same file, so the new one was copied and the publish went on.
