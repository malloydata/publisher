---
section: operators
breaking: yes
situation: Several packages of `publisher.config.json` that read the same warehouse tables, at a start that publishes them (the first start, or one with `--init`)
before: the packages of one start can share one read of a table's columns
after: each package reads the columns of its own tables when it is published, so a table that ten packages read is read ten times. A later start that publishes nothing reads none of them again
action: none, unless the database limits or bills its catalog reads. Then expect one read of a table for each package that names it, at such a start
---
