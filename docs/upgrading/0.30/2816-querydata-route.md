---
section: clients
breaking: yes
situation: A client that calls `GET …/connections/{connectionName}/queryData` under `/api/v0/projects/…`, environment- or package-scoped
before: the route runs the SQL in its query string
after: the route answers 404
action: send the same `sqlStatement` and `options` in the body of `POST /api/v0/environments/{environmentName}/connections/{connectionName}/sqlQuery`, or its package-scoped form; the answer has the same shape
check: Search your clients for `queryData`, and for a generated client's `getQuerydata` and `getQuerydataInPackage`.
---
