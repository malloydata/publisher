---
section: operators
breaking: yes
situation: A standalone run of named sources (`sourceNames`) that builds an extract over a stored table which the run does not build
before: the extract's `dataAsOf` is the time of the run, so it looks newer than its data
after: the extract is as old as the table it read. One that is past its freshness limit answers 409 `SOURCE_REFUSED` until newer data is built. A time that an earlier run already recorded stays until the extract is built again
action: run the whole package, or name the table's source along with the extract
---
