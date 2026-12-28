---
section: authors
breaking: yes
situation: A model with a password or a signed link written into a table path or a `.sql()` text
before: the version is published
after: a new publish is refused with 424 `INPUTS_REFUSED`. It finds a link signed for S3, Google Cloud Storage or Azure, a password inside a URL, and a quoted connection string that has a password next to a host, server, user or database. It does not find other forms of secret. A version that is already published is not refused: it keeps loading and answering
action: give a [connection](../../connections.md) the credentials, write the plain path or table in the model, and publish a new version. For a file in a bucket, use a [DuckDB connection](../../connections.md#environment-level-duckdb-connections) with an `attachedDatabases` entry: `s3Connection` and `gcsConnection` take the bucket's own keys, not a signed link, and the model reads `s3://…` or `gs://…`; `azureConnection` takes the signed link itself as `sasUrl`, and the model reads `az://<account>.blob.core.windows.net/<container>/…`. For a signed link to somebody else's S3 or Google Cloud Storage bucket, or a password in a web address, copy the file into the package or into storage of your own. For a database, use a Postgres, MySQL or SQL Server connection, whose settings take the `password`, or a `postgresConnection` entry of `attachedDatabases` where DuckDB reads Postgres. If the old text was seen by others, make a new credential
check: Run `rg -ni "x-(amz|goog)-signature=|[?&]sig(nature)?=|://[^/:@\s]*:[^/@\s]+@|(password|pwd)\s*=" -g '*.malloy' -g '*.malloynb'` in your packages. A filter on a column named `password` is found too, but is not refused.
---
