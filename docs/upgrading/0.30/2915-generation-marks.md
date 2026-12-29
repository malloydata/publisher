---
section: operators
breaking: no
situation: A standalone run after a run, a version or a package was deleted ([#2831](https://github.com/malloydata/publisher/issues/2831))
before: the run could give its table the generation a deleted run had already used, or a lower one
after: the store has a new table, `stored_generation_marks`, that keeps each address's highest generation when a run's record is deleted; a standalone run numbers its build past it, and past the build stamp on the table it replaces. The table covers only runs recorded on 0.30.0: once a run recorded on an earlier release is deleted, only the build stamp still protects its number
action: nothing; the table is added at startup
rollback: 0.29.x opens the store and ignores `stored_generation_marks`.
---
