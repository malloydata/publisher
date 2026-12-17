---
"@malloy-publisher/server": minor
---

The main API's storage-destination table listing and file cleanup are removed; use the admin API's catalog resources

**[breaking] `GET /api/v0/environments/{env}/storageDestinations/{destination}/schemas/{schema}/tables` and `POST /api/v0/environments/{env}/storageDestinations/{destination}/fileCleanups`, deprecated since 0.10.1, are removed, and answer 404.** The `storage_destination_routes` counter label goes with them, and so do the `StorageTable`, `StorageFileCleanupRequest` and `StorageFileCleanup` schemas and the `storage-destinations` tag of the API spec. Dropping a stored table in a destination (`DELETE …/packages/{pkg}/storageDestinations/{destination}/materializedTables/{table}`) is unchanged. **What to do:** list a destination's tables with the admin API's `GET /catalogs/{catalog}/schemas/{schema}/tables`, and reclaim storage with `DELETE /catalogs/{catalog}/snapshots?olderThan=…` (`admin-api-doc.yaml`). See *Upgrading to 0.27.0*, at the top of these notes.

## Upgrading

### API clients and hosts

| Situation | Before | After | What to do |
| --- | --- | --- | --- |
| `GET …/environments/{env}/storageDestinations/{destination}/schemas/{schema}/tables` and `POST …/storageDestinations/{destination}/fileCleanups` (deprecated since 0.10.1) | Listed a destination's tables, and reclaimed a DuckLake destination's dropped files, with `Deprecation: true`, counted as `storage_destination_routes` | 404, and gone from the API spec with their schemas | The admin API's `GET /catalogs/{catalog}/schemas/{schema}/tables` and `DELETE /catalogs/{catalog}/snapshots?olderThan=…` (`admin-api-doc.yaml`) |

### Metrics

| Metric | After | What to do |
| --- | --- | --- |
| `publisher_deprecated_usage_total{feature="storage_destination_routes"}` | Gone: the routes are removed, and answer 404 | Drop it from dashboards and alerts; read it on 0.26.x first (section 4) |
