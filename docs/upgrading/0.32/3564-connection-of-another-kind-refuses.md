---
section: operators
breaking: yes
situation: (0.32.6) A published version whose connection became another kind of database, such as Postgres in place of DuckDB, with `refuseOnDrift` off or under `inputs.policy` `host`
before: the change is reported, and only a source with an access rule is refused
after: every source that reads that connection answers 409 `SOURCE_REFUSED`, as it does by default, and `/status` lists it under `degraded`. Sources on other connections answer as before, and so does a connection whose new type is the same kind of database, such as DuckLake in place of DuckDB ([contracts](../../inputs.md#2-contracts))
action: publish a new version of the package, or set the connection back to the kind of database that the version was published on
check: Find connections whose type you changed to another kind of database since the versions that read them were published.
---
