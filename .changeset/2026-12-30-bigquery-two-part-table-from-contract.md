---
"@malloy-publisher/server": patch
---

A BigQuery table written as `dataset.table` is found in a version's contract

BigQuery puts the connection's project before a table written as a dataset and a table, so a version's contract holds the table as `project.dataset.table`. A read of the contract looked for the two-part name only, found nothing, and the version was handled as one whose contract lacks the table: a build run over it could not be planned (`a table the version's contract lacks`), and the models over its stored tables were not saved. The read now also looks under the project the connection's own configuration names: `defaultProjectId`, else the `project_id` of its service account key, else `billingProjectId`, as the connection itself takes them.

A BigQuery connection that names none of the three, and takes its project from the credential it finds when it connects, is not covered. There the failure now says so, in the run's error and in the warning of a bind that could not save its models: set `defaultProjectId` on the connection, or write the table as `project.dataset.table`.
