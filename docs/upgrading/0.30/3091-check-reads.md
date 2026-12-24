---
section: operators
breaking: no
situation: When Publisher reads the warehouse's catalog for a published version
before: on each load, and an extract's origin is described then too
after: in the background after each load, on a reload, after an edit of a connection the version reads, and again while a check could not finish
action: none; a connection edit now costs one schema read of each table its loaded versions read
rollback: 0.29.x ignores the stored checks, and each load checks before it answers.
---
