---
"@malloy-publisher/server": patch
---

Deleting a package's last version drops its `scope: "package"` tables, as deleting the package does

`DELETE …/packages/{pkg}/versions/{version}` on a package's only version removes the package too, but it left the package's `scope: "package"` materialized tables in the warehouse with no record naming them. It now drops them before the package is removed, as a package delete does: the package's builds are stopped first, and a drop that fails fails the delete with `DELETE_INCOMPLETE`, the version intact, so a retry finishes it. Drop by hand any table an earlier last-version delete left behind.
