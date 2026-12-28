---
section: operators
breaking: yes
situation: (0.30.1) A published version with an `#(extract)` whose query reads a table that no other source of the package reads
before: the version's contract does not hold the table. When a column of it changes type, nothing is reported, and a build can store other rows
after: a version published on 0.30.1 holds the table, and every extract that reads it stops building once a column it holds changes type or is gone; readers keep the last good copy. A version published earlier builds as before, with the package warning `load-extract-unchecked` for each such extract. A version published on 0.30.1 while the table could not be read gets the same warning, and that extract's builds fail with `code: source_refused`. An extract over a table with a column whose type a contract cannot store builds as before, in every version, with the same warning naming the table
action: publish each version that has the warning again, as a new version, while the extract's database answers
check: Look for packages that declare `#(extract)` and were published before 0.30.1.
rollback: An earlier 0.30 reads the new contract, warns of nothing, and builds such an extract without the check when its contract lacks the table.
---
