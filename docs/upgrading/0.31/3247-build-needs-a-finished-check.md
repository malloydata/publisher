---
section: operators
breaking: yes
situation: A run of a published version, while the check of an input that a build reads cannot finish: the database does not answer, or the connection's login may query the table but not read its catalog
before: the input keeps the answer of the last check that finished, so the build goes on
after: the build fails with `source_refused` and `retryable: true`, and the table built before keeps serving and stays in the run's manifest
action: run it again when the database answers. Where each run fails so, grant the connection's login the right to read the catalog of the tables that the package reads
rollback: 0.30.x builds a stored table also when the check of what it reads could not finish.
---
