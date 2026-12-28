---
section: clients
breaking: yes
situation: A host binds its build manifest (`manifestLocation`) to a version and names no `contractLocation`
before: the version compiled against the tables as they were at each load, unchecked, with the warning `load-contract-absent`, `capture_set_aside`
after: the version keeps the contract that the server captured, and is checked against it. When a table loses a column or a column changes its type, a source that reads it is refused with 409 `SOURCE_REFUSED` until the table is as before or a new version is published. `GET …/versions/{v}/contract` answers it, where it was 404. `capture_set_aside` is no longer reported
action: publish a new version when a table's columns change
check: Find code that looks for `capture_set_aside`, and placements and manifest binds that send a `manifestLocation` and no `contractLocation`.
---
