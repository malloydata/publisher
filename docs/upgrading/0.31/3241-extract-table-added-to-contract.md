---
section: operators
breaking: yes
situation: An `#(extract)` whose own query reads a table that its version's input contract lacks, so the package has the warning `load-extract-unchecked`
before: the warning stays until the package is published again. Where the version was published before 0.30.1, or a contract could not store the type of one of the table's columns, the extract is built without a check of the table. Where 0.30.1 or 0.30.2 could not read the table at the publish, its builds fail with `code: source_refused`
after: the server reads the table at its first start on 0.31.0, adds it to the contract, whatever types its columns have, and the warning is gone, with nothing published. From then on a build of the extract fails with `source_refused` once a column that the contract holds is gone or has another type; readers keep the last good copy. While the table cannot be read, the warning stays and the extract is built or refused as before. An extract that the plan refuses has its refusal alone, not this warning beside it. No version published on 0.31.0 gets the warning
action: let the server reach the databases of your extracts at its first start on 0.31.0. If a build then fails for a changed column, publish a version whose extract casts it
check: Look for the warning `load-extract-unchecked` in your packages before you upgrade.
---
