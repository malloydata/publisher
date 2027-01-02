---
section: operators
breaking: no
situation: You change the project of a BigQuery connection, and want the published versions to read the same table names in the new project
before: there is no setting for it
after: an environment has a field `tableMoves`. `refuse` is the default. With `follow`, the published versions are compiled for the new project and read the tables there, each under its contract as it is, which does not change. Until a version is compiled for the new project, what reads such a name answers 503 `INPUT_CHECK_PENDING` with `Retry-After`. A name that cannot be followed is refused, as under `refuse`. A version whose contract holds one table name under two projects is not refused where the connection names one of them: it reads that one, and under `refuse` the log of a start names each (`The contract of a version holds a table name under several projects`)
action: nothing, if you want the sources refused. To have the versions follow, set `tableMoves` to `follow` on the environment before you change the project, in a `PATCH`, or beside `connections` for an environment in `publisher.config.json`. Where the project was changed before the upgrade, set it at the first start on 0.33.0. Then build the stored tables and extracts again: those of the old project are not read for the new one. See [When the versions follow a BigQuery project](../../inputs.md#when-the-versions-follow-a-bigquery-project). An environment that shares a contract (`contractLocation`) with one of another project can use it too
rollback: 0.32.x ignores `tableMoves`, so its versions do not follow a changed project.
---
