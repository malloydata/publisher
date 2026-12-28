---
"@malloy-publisher/server": minor
---

An environment update no longer moves a storage destination that published versions read

A `POST` or `PATCH` of an environment that would move a storage destination while published versions read their tables there answers 409 `DESTINATION_IN_USE`, with the versions in `affectedVersions`. That destination stays as it was, and the rest of the request is applied. A move is a new `storage.bucketUrl`, S3 endpoint, Azure account, catalog database, `metadataSchema` or `destinationSchema` and, where no `storage.bucketUrl` is set, a new host or port of the catalog's server. A new password, role or SSL setting, and removing the destination, are accepted as before.

**Migration:** archive the versions it names and send the update again, or add the new place as a destination of its own and publish versions that use it.
