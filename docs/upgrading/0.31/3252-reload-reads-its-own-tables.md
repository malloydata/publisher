---
section: authors
breaking: yes
situation: Two packages served with no version (watch mode) that read the same warehouse table, after a column of it was added, dropped or retyped
before: a `?reload=true` of one package reads the table's columns again for both, so the other one sees the change at its next save
after: a reload reads the columns again for its own package only. The other package keeps the columns that it read, also through its saves, until it is reloaded itself. Until then a new column is not there for it, a query of a dropped one fails at the database, and a retyped one can answer wrong values
action: after a change to a table, reload every package served with no version that reads it, with `GET …/packages/{pkg}?reload=true` or the `reload_package` tool
---
