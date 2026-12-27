---
section: operators
breaking: yes
situation: A version that an earlier release published and whose input contract was never captured, or lacks a table that the version reads
before: each load reads its tables' columns, and where a database does not answer, or refuses the SQL of a `.sql()` source, the whole version fails to load; a later request loads it again
after: after the first start is ready, the server reads the columns of the version's tables once, keeps them as its contract, and later starts read none. Until then the version answers `load_failed` in `GET /status`, or serves the files that its contract covers. Where a table cannot be read, or the database refuses the SQL of a `.sql()` source, the version loads all the same: the files that read it are refused, with a 503 when the database did not answer, the others answer, and it is tried again when a query names the version. What was read for the files that answer is kept too, so a later start serves those with their stored tables and reads no table for it. No stored table's address changes
action: do not take a version that loaded for one whose files all answer: read the refusal of the file that you query. Let the server reach the warehouses once after the upgrade, before you rely on a start while one is away
---
