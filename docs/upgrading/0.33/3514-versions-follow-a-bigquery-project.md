---
section: operators
breaking: no
situation: You change the project of a BigQuery connection, and want the published versions to read the same table names in the new project
before: there is no setting for it
after: an environment has a field `tableMoves`. `refuse` is the default. With `follow`, the published versions are compiled for the new project and read the tables there, each under its contract as it is, which does not change
action: nothing, if you want the sources refused. To have the versions follow, set `tableMoves` to `follow` on the environment before you change the project. See [When the versions follow a BigQuery project](../../inputs.md#when-the-versions-follow-a-bigquery-project). An environment that shares a contract (`contractLocation`) with one of another project can use it too
check: A version whose contract holds one table name under two projects is not refused where the connection names one of them: it reads that one. To see which, compile a query of the source with `includeSql` and read the table in its SQL
---
