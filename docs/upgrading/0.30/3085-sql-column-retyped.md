---
section: operators
breaking: no
situation: A stored table that reads a `.sql()` source, in a published version, when the type of a column that SQL returns changed after the publish
before: a build names the table from the column types the database has at that moment
after: the server and its builds both name the table from the types in the version's input contract, so a table 0.29.x built under the new type can be rebuilt once
action: none; allow for one extra build of that table after the upgrade. Publish a new version to use the new type
rollback: A stored table whose upstream column was retyped after the publish is rebuilt once more on 0.29.x.
---
