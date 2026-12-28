---
section: operators
breaking: yes
situation: A `POST` or `PATCH` of an environment that moves a storage destination while published versions read their tables there. A move is a new `storage.bucketUrl`, S3 endpoint, Azure account, catalog database, `metadataSchema` or `destinationSchema` and, where no `storage.bucketUrl` is set, a new host or port of the catalog's server
before: the destination is moved
after: 409 `DESTINATION_IN_USE`, with the versions in `affectedVersions`. The destination stays as it was, and the rest of the request is applied. A new password, role or SSL setting is accepted, and so is removing the destination
action: archive those versions and send the update again, or add the new place as a destination of its own and publish versions that use it
rollback: 0.30.x moves a storage destination again while published versions read their tables there.
---
