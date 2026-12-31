---
"@malloy-publisher/server": patch
---

Simulated materialization plans a source on a `publisher` proxy as the host would

**A `storage=` source on a `publisher` proxy is now simulated.** Under `--materialize-simulate`, a source whose connection is a proxy to a host Publisher was refused with `storage_source_unsupported` before any other check ran. That is the normal case for an author whose connections all proxy to the host. Now, in an unversioned package, the source is planned as the type of the host connection the proxy stands for. A Postgres, BigQuery or Snowflake source is admitted. A DuckLake source keeps the host's rule against author SQL. Any other type is refused, and the message says the host would refuse it too. The rest of the checks (parameters, givens, merge keys, gates, the served copy) now run, and the source gets a simulated table.

- Its row count, bytes and build cost come from the host's stats route (`method: "host"`). A table named without a schema on a host other than DuckLake is the exception: its catalog is read through the proxy.
- A query is served from the simulated table when the destination `storage=` names is declared on this server and its catalog exists.
- When the destination is not declared here (it is the host's), the table is still simulated, its queries are answered live, and a `destination` fact says why.
- The package-scope compile (`compile_model` at `scope: "package"`) plans the source the same way as the reload, so it reports the host's verdict too.
- For a source on one of this server's own connections, a `storage=` destination this server does not declare is now reported as a configuration error, with the fix (`basis: "exact"`), instead of as the host's.

A published version on a simulating server, and every server without simulation, still refuses a proxy source as before: the host builds it. A proxy whose host did not report its connection type is refused too.

Covers #2188
