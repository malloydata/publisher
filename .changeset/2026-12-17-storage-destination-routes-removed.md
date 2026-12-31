---
"@malloy-publisher/server": minor
---

The main API's storage-destination table listing and file cleanup are removed; use the admin API's catalog resources

**[breaking] `GET /api/v0/environments/{env}/storageDestinations/{destination}/schemas/{schema}/tables` and `POST /api/v0/environments/{env}/storageDestinations/{destination}/fileCleanups`, deprecated since 0.10.1, are removed, and answer 404.** The `storage_destination_routes` counter label goes with them, and so do the `StorageTable`, `StorageFileCleanupRequest` and `StorageFileCleanup` schemas and the `storage-destinations` tag of the API spec. Dropping a stored table in a destination (`DELETE …/packages/{pkg}/storageDestinations/{destination}/materializedTables/{table}`) is unchanged. **What to do:** list a destination's tables with the admin API's `GET /catalogs/{catalog}/schemas/{schema}/tables`, and reclaim storage with `DELETE /catalogs/{catalog}/snapshots?olderThan=…` (`admin-api-doc.yaml`). See `docs/upgrading-to-0.27.md`.
