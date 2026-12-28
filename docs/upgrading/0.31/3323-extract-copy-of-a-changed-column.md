---
section: operators
breaking: yes
situation: An `#(extract)` has a stored copy whose columns differ from the contract of its version, since a column of its origin table changed type before the copy was built
before: once a check has run, its readers answer 409 `SOURCE_REFUSED` with `load-type-field-mismatch`. With `refuseOnDrift` off, they answer from the copy
after: its readers answer 409 `SOURCE_REFUSED` with `load-type-field-mismatch` from the first query on, and `/status` shows the extract as `refused`. They answer again once it is built again, which needs the column to have its earlier type, or a new version of the package. With `refuseOnDrift` off, some differing copies are refused until they are built again
action: build the extract again. With `refuseOnDrift` off, do it before the upgrade for each extract whose copy `/status` reports as different
---
