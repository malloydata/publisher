---
section: operators
breaking: no
situation: The stored copy of an `#(extract)` was changed by hand in the managed database after its build: a column dropped, or a number column made text
before: once a check has run, every reader of the extract answers 409 `SOURCE_REFUSED`, with `load-type-field-missing` or `load-type-field-mismatch`, while `refuseOnDrift` is on, its default
after: its readers go on answering from the copy as its build left it, after a restart too, since both the rows and the columns are read at the snapshot that the build made. Where that snapshot was expired by hand, they answer 409 `SOURCE_REFUSED` with `load-table-unbuilt`, as for a copy that is not built yet
action: none. Build the extract again to replace the changed table, or an expired snapshot
---
