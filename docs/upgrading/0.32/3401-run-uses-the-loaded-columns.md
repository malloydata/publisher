---
section: clients
breaking: no
situation: A column that a stored table reads changes in the database, and the package has no version
before: a run can read the column again, if the schema cache was cleared since the load, and build the table at a new address
after: a run uses the columns and types that the package was last loaded with, so the address moves at the next reload, not at the next run. A published version is not affected: its types come from its input contract
action: reload the package after such a change, and then run the build
---
