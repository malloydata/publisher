---
"@malloy-publisher/server": minor
---

The legacy `GET …/connections/{connectionName}/queryData` route is removed

**[breaking]** `GET /api/v0/projects/{projectName}/connections/{connectionName}/queryData`, and its package-scoped form `…/packages/{packageName}/connections/{connectionName}/queryData`, now answer 404. They were the last raw-SQL routes that took the SQL in the query string. The `/api/v0/environments/…` API has not had them since the operational-guards changes; only the legacy `/api/v0/projects/…` alias still did. Send the same `sqlStatement` (and `options`) in the body of `POST …/connections/{connectionName}/sqlQuery`, which answers the same `QueryData` shape, under the same row, byte and timeout caps and the same access record. The `/api/v0/environments/…` form of `sqlQuery` is the one to move to; the `/api/v0/projects/…` aliases stay, deprecated, until the v0 retirement. **What to do:** search your clients for `queryData` (a generated client's `getQuerydata`) and switch each call to `sqlQuery`.
